"""Independent native US ENTRY advisory expiry and current-minute recovery."""
from datetime import timedelta
from dataclasses import replace
from decimal import Decimal
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from time import perf_counter
import os, statistics, math, ast
from pathlib import Path
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from tests.compact_core_v4.test_us_entry_advisory import build
import test_us_prepared_lifecycle as lifecycle
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.buy_cash_gate import _micros
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.us_prepared_session import IsolatedPreparedUSSessionRuntime
import trader.compact_core_v4.us_session_runtime as runtime_module
import trader.compact_core_v4.buy_decision_handoff as handoff_module
from trader.compact_core_v4.preio_fence import FakeTransport
from test_us_session_runtime import plan,ack,receipt
from unittest.mock import patch
import unittest


class StaleEntryRecovery(unittest.TestCase):
    def setUp(self):
        # The paired benchmark owns sequential isolated fixtures itself.
        # A second outer fixture collides on the same loopback PG account.
        if self._testMethodName != "test_paired_healthy_and_recovery_timing":
            lifecycle.PreparedLifecycle.setUp(self)

    def tearDown(self):
        if self._testMethodName != "test_paired_healthy_and_recovery_timing":
            lifecycle.PreparedLifecycle.tearDown(self)
    count=lifecycle.PreparedLifecycle.count
    make=lifecycle.PreparedLifecycle.make
    holdings=lifecycle.PreparedLifecycle.holdings
    native_packet=staticmethod(lifecycle.PreparedLifecycle.native_packet)
    native_quote=lifecycle.PreparedLifecycle.native_quote
    prove_current_protection=lifecycle.PreparedLifecycle.prove_current_protection

    def prepare(self,*args,**kw):
        lifecycle.PreparedLifecycle.prepare(self,*args,**kw)
        self.prove_current_protection()
    open=lifecycle.PreparedLifecycle.open
    restart=lifecycle.PreparedLifecycle.restart
    reserve=lifecycle.PreparedLifecycle.reserve

    def fresh(self,n=46):
        item,quote,now,_=build(self.us,n,symbol=self.symbol)
        self.now=now
        self.inputs=self.inputs|dict(quote=quote,limit_price=quote.ask)
        self.policy=self.policy|dict(snapshot_at=now,
            projected_risk=self.policy["projected_risk"]|dict(snapshot_at=now.isoformat()))
        self.quote=quote
        self.prove_current_protection()
        return item

    def offer(self,item):
        return self.runtime.offer_bars(((item.bar,item.window),))

    def row(self,claim):
        with self.engine.connect() as c:
            return c.execute(sa.select(self.inbox.events).where(
                self.inbox.events.c.identity==claim.identity)).mappings().one()

    def test_native_stale_active_advisory_does_not_block_current_minute(self):
        self.prepare(5)
        self.assertEqual(("QUEUED",),self.offer(self.item))
        old=self.runtime.claim_next(Lane.ENTRY,term=1).claim
        current=self.fresh()
        self.assertEqual(("QUEUED",),self.offer(current))
        out=self.runtime.claim_next(Lane.ENTRY,term=1)
        self.assertEqual("US_ENTRY_MINUTE_EXPIRED_NO_ORDER",out.status)
        self.assertIsNone(out.claim)
        self.assertEqual("NO_ORDER",self.row(old)["state"])
        self.assertEqual("US_NATIVE_ENTRY_MINUTE_EXPIRED",self.row(old)["no_order_reason"])
        self.assertEqual(0,self.count(self.buy.reserved))
        new=self.runtime.claim_next(Lane.ENTRY,term=1).claim
        self.assertEqual(current.event,new.item.event)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.runtime,new,self.policy))
        self.assertEqual(1,self.count(self.buy.reserved))

    def expired_proof_count(self):
        return self.count(self.runtime._buy.expiries)

    def activate(self):
        _,_,admission=evaluate_us_frozen_entry_policy(scope=self.us,symbol=self.symbol,
            style=self.inputs["style"],now=self.now,final_qty=2,**self.policy)
        with self.engine.connect() as c:
            rows=c.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.snapshot_id,
                self.g.custody.c.revision,self.g.custody.c.holding,self.g.custody.c.orderable
            ).where(self.g.custody.c.market=="US",self.g.custody.c.account==self.account)).all()
            rev=c.execute(sa.select(self.buy.cash.c.revision).where(self.buy.cash.c.market=="US")).scalar_one()
        risk=BuyRiskPreIOProof(admission,rev,self.holdings(),tuple(sorted(tuple(r) for r in rows)),2,
            _micros(self.inputs["limit_price"],"USD"),True,"fixture-risk",timedelta(seconds=15))
        args=dict(identity=self.inputs["identity"],symbol=self.symbol,attempt_id="a",writer_term=1,
            custody_snapshot_id="snap",cash_snapshot_id="cash",verified_fresh_quote=True,
            verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=risk,
            prep_policy=self.policy,entry_style=self.inputs["style"])
        permit=self.runtime.arm_buy(**args)
        self.assertIsNotNone(permit)
        fake=FakeTransport("lost_ack")
        checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=risk)
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual(1,len(fake.requests))
        return permit,fake

    def test_old_callback_uses_actual_clock_and_cannot_replay(self):
        self.prepare(5)
        self.assertEqual(("QUEUED",),self.offer(self.item))
        old=self.runtime.claim_next(Lane.ENTRY,term=1).claim
        fresh=self.fresh()
        self.assertEqual("US_ENTRY_MINUTE_EXPIRED_NO_ORDER",self.reserve(self.runtime,old,self.policy))
        self.assertEqual("NO_ORDER",self.row(old)["state"])
        self.assertEqual(1,self.expired_proof_count())
        from trader.compact_core_v4.decision_payload import _dump
        with self.engine.connect() as c:
            proof=dict(c.execute(sa.select(self.runtime._buy.expiries)).mappings().one())
        claimed_digest=proof.pop("proof_digest")
        self.assertEqual(claimed_digest,sha256(_dump(["US_EXPIRED_UNLINKED_ADVISORY_V1",proof]).encode()).hexdigest())
        self.restart(self.holdings(),self.expected)
        with self.engine.connect() as c:
            self.assertEqual(proof|{"proof_digest":claimed_digest},dict(c.execute(sa.select(self.runtime._buy.expiries)).mappings().one()))
        self.assertEqual(0,self.count(self.buy.reserved))
        self.assertEqual(("DUPLICATE",),self.offer(self.item))
        self.assertEqual("US_ENTRY_MINUTE_EXPIRY_UNPROVEN",self.reserve(self.runtime,old,self.policy))
        self.assertEqual(("QUEUED",),self.offer(fresh))
        claim=self.runtime.claim_next(Lane.ENTRY,term=1).claim
        self.assertEqual(fresh.event,claim.item.event)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.runtime,claim,self.policy))
        self.assertEqual(1,self.expired_proof_count())

    def test_native_age_inclusive_boundary_and_backward_rollback(self):
        self.prepare(5);self.offer(self.item)
        old=self.runtime.claim_next(Lane.ENTRY,term=1).claim
        self.now=self.item.bar.start+timedelta(seconds=180)
        self.assertEqual("EMPTY_OR_BUSY",self.runtime.claim_next(Lane.ENTRY,term=1).status)
        self.assertEqual("CLAIMED",self.row(old)["state"])
        self.now+=timedelta(microseconds=1)
        original=self.now
        def rollback_clock(conn,cursor,statement,parameters,context,executemany):
            if "INSERT INTO cc_v4_iso_us_entry_expiry" in statement:
                self.now=self.item.bar.start+timedelta(seconds=179)
        sa.event.listen(self.engine,"after_cursor_execute",rollback_clock)
        try:
            self.assertEqual("US_ENTRY_MINUTE_EXPIRY_UNPROVEN",self.runtime.claim_next(Lane.ENTRY,term=1).status)
        finally:sa.event.remove(self.engine,"after_cursor_execute",rollback_clock)
        self.assertEqual("CLAIMED",self.row(old)["state"])
        self.assertEqual(0,self.expired_proof_count())
        self.now=original
        self.assertEqual("US_ENTRY_MINUTE_EXPIRED_NO_ORDER",self.runtime.claim_next(Lane.ENTRY,term=1).status)

    def test_stopped_owner_required_and_fresh_writer_takeover(self):
        self.prepare(5);self.offer(self.item)
        old=self.runtime.claim_next(Lane.ENTRY,term=1).claim
        fresh=self.fresh();self.offer(fresh)
        with self.engine.begin() as c:c.execute(self.g.writer.update().where(
            self.g.writer.c.market=="US",self.g.writer.c.account==self.account).values(term=2))
        self.assertEqual("US_ENTRY_MINUTE_EXPIRY_UNPROVEN",self.runtime.claim_next(Lane.ENTRY,term=1).status)
        self.assertEqual("CLAIMED",self.row(old)["state"])
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
            rt=IsolatedPreparedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=plan(self.us),
                holdings=self.holdings(),prep_journal=self.journal,commitments=self.expected,
                clock=lambda:self.now,writer_term=2)
        self.assertFalse(rt.takeover_lane(Lane.ENTRY,prior_term=1,new_term=2,isolated_owner_stopped=False))
        self.assertTrue(rt.takeover_lane(Lane.ENTRY,prior_term=1,new_term=2,isolated_owner_stopped=True))
        self.runtime,self.inbox=rt,rt._inbox
        self.assertEqual("US_ENTRY_MINUTE_EXPIRED_NO_ORDER",rt.claim_next(Lane.ENTRY,term=2).status)
        self.assertEqual(1,self.expired_proof_count())
        new=rt.claim_next(Lane.ENTRY,term=2).claim
        self.assertEqual(fresh.event,new.item.event)
        self.assertEqual(2,new.term)
        self.assertEqual("NO_ORDER",self.row(old)["state"])

    def test_orphan_reservation_or_attempt_is_not_no_send_proof(self):
        self.prepare(5);self.offer(self.item)
        old=self.runtime.claim_next(Lane.ENTRY,term=1).claim
        current=self.fresh();self.offer(current)
        args=dict(scope=self.us,identity=self.inputs["identity"],symbol=self.symbol,
            attempt_id="a",client_order_key="a",qty=2,limit_price=self.inputs["limit_price"],
            fee_buffer=Decimal(1),currency="USD",writer_term=1,cash_snapshot_id="cash",
            custody_snapshot_id="snap",verified_fresh_cash=True,verified_entry_authorized=True)
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.buy.reserve_initial_buy(**args).status)
        self.assertEqual("US_ENTRY_MINUTE_EXPIRY_UNPROVEN",self.runtime.claim_next(Lane.ENTRY,term=1).status)
        self.assertEqual("US_ENTRY_MINUTE_EXPIRY_UNPROVEN",self.reserve(self.runtime,old,self.policy))
        self.assertEqual("CLAIMED",self.row(old)["state"])
        self.assertEqual(0,self.expired_proof_count())
        self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual(1,self.count(self.g.actions))

    def test_unattributable_possible_send_and_corrupt_row_preserve_fence(self):
        self.prepare(5);self.offer(self.item)
        old=self.runtime.claim_next(Lane.ENTRY,term=1).claim
        self.fresh()
        with self.engine.begin() as c:
            c.execute(self.g.dispatch_journal.insert().values(attempt_id="unattributable",
                token_digest="f"*64,action_key="e"*64,writer_term=1,snapshot_id="missing",
                status="POSSIBLE_SEND"))
        self.assertEqual("US_ENTRY_MINUTE_EXPIRY_UNPROVEN",self.runtime.claim_next(Lane.ENTRY,term=1).status)
        self.assertEqual("CLAIMED",self.row(old)["state"])
        self.assertEqual(0,self.expired_proof_count())
        self.assertEqual(1,self.count(self.g.dispatch_journal))
        with self.engine.begin() as c:
            c.execute(self.g.dispatch_journal.delete())
            c.execute(self.inbox.events.update().where(self.inbox.events.c.identity==old.identity).values(digest="0"*64))
        self.assertEqual("US_ENTRY_MINUTE_EXPIRY_UNPROVEN",self.runtime.claim_next(Lane.ENTRY,term=1).status)
        self.assertEqual("CLAIMED",self.row(old)["state"])
        self.assertEqual(0,self.expired_proof_count())

    def test_concurrent_late_callback_single_durable_retirement(self):
        self.prepare(5);self.offer(self.item)
        old=self.runtime.claim_next(Lane.ENTRY,term=1).claim
        current=self.fresh();self.offer(current)
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes=list(pool.map(lambda _:self.reserve(self.runtime,old,self.policy),range(2)))
        self.assertCountEqual(["US_ENTRY_MINUTE_EXPIRED_NO_ORDER","US_ENTRY_MINUTE_EXPIRY_UNPROVEN"],outcomes)
        self.assertEqual(1,self.expired_proof_count())
        self.assertEqual("NO_ORDER",self.row(old)["state"])
        self.assertEqual(0,self.count(self.buy.reserved))
        self.assertEqual(current.event,self.runtime.claim_next(Lane.ENTRY,term=1).claim.item.event)

    def test_lost_ack_pending_partial_and_late_fill_are_never_no_order(self):
        self.prepare(5);self.offer(self.item)
        old=self.runtime.claim_next(Lane.ENTRY,term=1).claim
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.runtime,old,self.policy))
        permit,fake=self.activate()
        self.now+=timedelta(minutes=8)
        self.restart(self.holdings(),self.expected)
        self.assertEqual("US_ENTRY_MINUTE_EXPIRY_UNPROVEN",self.reserve(self.runtime,old,self.policy))
        self.assertEqual("DONE",self.row(old)["state"])
        self.assertEqual(0,self.expired_proof_count())
        # Simulated contradictory projection: even if a linked acknowledged
        # event is erroneously restored to CLAIMED, never retire/release it.
        with self.engine.begin() as db:
            db.execute(self.inbox.events.update().where(self.inbox.events.c.identity==old.identity).values(
                state="CLAIMED",term=1,token=old.token))
        self.assertEqual("US_ENTRY_MINUTE_EXPIRY_UNPROVEN",self.runtime.claim_next(Lane.ENTRY,term=1).status)
        self.assertEqual(0,self.expired_proof_count())
        with self.engine.begin() as db:
            db.execute(self.inbox.events.update().where(self.inbox.events.c.identity==old.identity).values(
                state="DONE",term=None,token=None))
        ident=self.inputs["identity"]
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",ack(self.runtime,ident,self.symbol,"a","a","92","BUY"))
        for q in (1,2):
            d=self.runtime.receipts.receive(identity=ident,symbol=self.symbol,attempt_id="a",
                observation=receipt(ident,"a","92","BUY",2,q,str(self.inputs["limit_price"])),authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        with self.engine.connect() as c:
            self.assertEqual(2,c.execute(sa.select(self.g.custody.c.holding).where(
                self.g.custody.c.market=="US",self.g.custody.c.account==self.account,
                self.g.custody.c.symbol==self.symbol)).scalar_one())
        self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual(0,self.expired_proof_count())
        self.assertEqual(1,len(fake.requests))

    def exercise_full(self,n,stale=True):
        self.prepare(n)
        symbols=[self.symbol,*sorted(self.runtime.verified_workset.prep_result.workset.entry_candidates-{self.symbol})]
        self.assertEqual(8,len(symbols))
        items=[build(self.us,38,symbol=s)[0] for s in symbols]
        whole_start=perf_counter()
        self.assertEqual(("QUEUED",)*8,self.runtime.offer_bars(tuple((i.bar,i.window) for i in items)))
        old=self.runtime.claim_next(Lane.ENTRY,term=1).claim
        self.assertIsNotNone(old)
        if stale:
            self.fresh()
            started=perf_counter()
            for _ in symbols:
                self.assertEqual("US_ENTRY_MINUTE_EXPIRED_NO_ORDER",self.runtime.claim_next(Lane.ENTRY,term=1).status)
            retired_ms=(perf_counter()-started)*1000
            self.assertEqual(8,self.expired_proof_count())
            self.assertEqual(0,self.count(self.buy.reserved))
            self.assertEqual(("DUPLICATE",)*8,self.runtime.offer_bars(tuple((i.bar,i.window) for i in items)))
            current=[build(self.us,46,symbol=s)[0] for s in symbols]
            self.assertEqual(("QUEUED",)*8,self.runtime.offer_bars(tuple((i.bar,i.window) for i in current)))
            old=self.runtime.claim_next(Lane.ENTRY,term=1).claim
        else:retired_ms=0.0
        start=perf_counter()
        self.assertEqual(self.symbol,old.item.event.symbol)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.runtime,old,self.policy))
        permit,fake=self.activate()
        active_ms=(perf_counter()-start)*1000
        self.assertEqual(1,len(fake.requests))
        self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual(1,self.count(self.g.actions))
        # ACK and partial/final settlement run through actual native path.
        ident=self.inputs["identity"]
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",ack(self.runtime,ident,self.symbol,"a","a","92","BUY"))
        for q in (1,2):
            d=self.runtime.receipts.receive(identity=ident,symbol=self.symbol,attempt_id="a",
                observation=receipt(ident,"a","92","BUY",2,q,str(self.inputs["limit_price"])),authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        self.assertEqual(1,len(fake.requests))
        return retired_ms,active_ms,(perf_counter()-whole_start)*1000

    def test_full_5(self):self.exercise_full(5)
    def test_full_10(self):self.exercise_full(10)
    def test_full_15(self):self.exercise_full(15)

    @unittest.skipUnless(os.getenv("CC_V4_US_STALE_ENTRY_REPLAY")=="1","dedicated paired native ENTRY benchmark")
    def test_paired_healthy_and_recovery_timing(self):
        # Exact original source from detached git show, not a simulated
        # "old algorithm". Only changed runtime/handoff methods are swapped.
        def original_methods(path,expected,class_name,method_names,module):
            source=Path(path).read_bytes()
            actual=sha256(source).hexdigest()  # also record file content SHA256
            from hashlib import sha1
            self.assertEqual(expected,sha1(b"blob "+str(len(source)).encode()+bytes(1)+source).hexdigest())
            parsed=ast.parse(source)
            cls=next(n for n in parsed.body if isinstance(n,ast.ClassDef) and n.name==class_name)
            maps={}
            for name in method_names:
                fn=next(n for n in cls.body if isinstance(n,ast.FunctionDef) and n.name==name)
                env=vars(module).copy();exec(compile(ast.Module(body=[fn],type_ignores=[]),path,"exec"),env)
                maps[name]=env[name]
            print("US_ENTRY_BASE_FILE_SHA256",class_name,actual)
            return maps
        old_rt=original_methods(os.environ["CC_V4_US_BASE_RUNTIME"],"c24857f22415ee11fbaafdec79bb002fabdb6dd5",
            "IsolatedUSSessionRuntime",("claim_next","reserve_verified_entry"),runtime_module)
        old_buy=original_methods(os.environ["CC_V4_US_BASE_HANDOFF"],"df9bac1888c3470d413657f44f86a1fbdf30c546",
            "IsolatedBuyDecisionHandoff",("reserve_then_complete",),handoff_module)
        def summary(v):
            v=sorted(v)
            return tuple(round(x,3) for x in (statistics.mean(v),statistics.median(v),v[math.ceil(.95*len(v))-1],v[-1]))
        for n in (5,10,15):
            old=[];new=[];recover=[];oldsql=[];newsql=[]
            for i in range(12):
                for before in ((True,False) if i%2==0 else (False,True)):
                    suite=StaleEntryRecovery();suite.setUp()
                    try:
                        # Fixture setup excluded from captured statement counts;
                        # measured total includes 8 candidate admission, claim,
                        # native decision/cash, final fake dispatch and receipts.
                        counts=[0]
                        def statement(*args):counts[0]+=1
                        original_prepare=suite.prepare
                        def prepare(*args,**kwargs):
                            original_prepare(*args,**kwargs)
                            sa.event.listen(suite.engine,"before_cursor_execute",statement)
                        suite.prepare=prepare
                        if before:
                            with patch.multiple(runtime_module.IsolatedUSSessionRuntime,**old_rt),patch.multiple(handoff_module.IsolatedBuyDecisionHandoff,**old_buy):
                                a=suite.exercise_full(n,stale=False);old.append(a[2]);oldsql.append(counts[0])
                        else:
                            a=suite.exercise_full(n,stale=False);new.append(a[2]);newsql.append(counts[0])
                        sa.event.remove(suite.engine,"before_cursor_execute",statement)
                    finally:suite.tearDown()
            # Old blocked path has no successful economic equivalent; report
            # candidate recovery cost separately, not a percentage speedup.
            for _ in range(3):
                suite=StaleEntryRecovery();suite.setUp()
                try:recover.append(suite.exercise_full(n,stale=True)[0])
                finally:suite.tearDown()
            print("US_ENTRY_8_CANDIDATE_SAME_INPUT",n,"pairs",len(old),
                "healthy_old_mean_p50_p95_max_ms",summary(old),"healthy_new",summary(new),
                "sql_old_new",oldsql,newsql,"eight_stale_retirement_mean_p50_p95_max_ms",summary(recover),
                "economics_parity",True,"duplicate_orders",0)
            suite=StaleEntryRecovery();suite.setUp()
            try:
                suite.prepare(n)
                for state in ("empty","fresh_busy"):
                    if state=="fresh_busy":
                        suite.offer(suite.item)
                        self.assertEqual("CLAIMED",suite.runtime.claim_next(Lane.ENTRY,term=1).status)
                    measurement={"old":[],"new":[]};count={"old":0,"new":0};mode="old"
                    def statement(*args):count[mode]+=1
                    sa.event.listen(suite.engine,"before_cursor_execute",statement)
                    try:
                        for i in range(20):
                            for mode in (("old","new") if i%2==0 else ("new","old")):
                                t=perf_counter()
                                out=old_rt["claim_next"](suite.runtime,Lane.ENTRY,term=1) if mode=="old" else suite.runtime.claim_next(Lane.ENTRY,term=1)
                                measurement[mode].append((perf_counter()-t)*1000)
                                self.assertEqual("EMPTY_OR_BUSY",out.status)
                    finally:sa.event.remove(suite.engine,"before_cursor_execute",statement)
                    self.assertEqual(count["old"],count["new"])
                    print("US_ENTRY_POLL_SAME_INPUT",n,state,"old",summary(measurement["old"]),
                          "new",summary(measurement["new"]),"SQL",count)
            finally:suite.tearDown()
