"""Actual native same-source final-send guards: fresh query bindings and locks."""
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from hashlib import sha256
import os,unittest
from decimal import Decimal
from trader.settlement.schema import applications
import sqlalchemy as sa
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from test_native_final_send_profile import ActualProfile

class NativeNegative(ActualProfile):
    def exercise(self,n):
        self.refresh()
        self.wire_start(self.rt,[NativeSubscription(s,"NASDAQ") if self.scope.market=="US" else NativeSubscription(s) for s in self.symbols])
        fake=FakeTransport();g=self.g;old_journals=[]
        def link(i):return self.reserve(self.claim_native(self.symbols[i],i+1))
        def block_receipt(symbol):
            with self.engine.begin() as c:c.execute(g.receipts.insert().values(market=self.scope.market,
                account=self.account,symbol=symbol,attempt_id="synthetic-orphan-"+symbol,
                digest=sha256(("synthetic-pending:"+symbol).encode()).hexdigest(),body={},state="PENDING"))
        def restore_receipt(symbol):
            with self.engine.begin() as c:
                self.assertEqual(1,c.execute(g.receipts.delete().where(g.receipts.c.attempt_id=="synthetic-orphan-"+symbol)).rowcount)
        # New pending physical receipt after a successful arm. Cached query
        # syntax may not cache any previous row or symbol.
        a=link(0);p=self.arm(a);block_receipt(a[3])
        self.assertEqual("FINAL_PREIO_FENCED",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        restore_receipt(a[3]);old_journals.append(a[1])
        self.assertEqual([],fake.requests)
        # A different action/attempt on the same fence; changed exact
        # active attempt after arm cannot use old accepted projection.
        b=link(1);p=self.arm(b)
        with self.engine.begin() as c:
            self.assertEqual(1,c.execute(g.actions.update().where(g.actions.c.action_key==b[0].action_key,
                g.actions.c.active_attempt_id==b[1]).values(active_attempt_id=None)).rowcount)
        self.assertEqual("FINAL_PREIO_FENCED",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        with self.engine.begin() as c:
            self.assertEqual(1,c.execute(g.actions.update().where(g.actions.c.action_key==b[0].action_key,
                g.actions.c.active_attempt_id.is_(None)).values(active_attempt_id=b[1])).rowcount)
        old_journals.append(b[1]);self.assertEqual([],fake.requests)
        # Denied prior to arm, then restored exact source, same reservation
        # can be armed once. No old result survives.
        d=link(2)
        # Genuine schema adverse rows, not real orders. Other account same
        # symbol must not inhibit; KR same physical second active must inhibit.
        foreign=sha256(b"synthetic-foreign-account").hexdigest()
        foreign_attempt="synthetic-foreign-active-"+d[3]
        foreign_digest=sha256(("synthetic-foreign-pending:"+d[3]).encode()).hexdigest()
        foreign_values=dict(attempt_id=foreign_attempt,market=self.scope.market,account=foreign,symbol=d[3],
            action_key=sha256(("foreign-action:"+d[3]).encode()).hexdigest(),writer_term=1,client_key=foreign_attempt,
            requested=1,filled=0,terminal=False)
        with self.engine.begin() as c:
            c.execute(g.reservations.insert().values(**foreign_values))
            c.execute(g.receipts.insert().values(market=self.scope.market,account=foreign,symbol=d[3],
                attempt_id=foreign_attempt,digest=foreign_digest,body={},state="PENDING"))
        if self.scope.market=="KR":
            same="synthetic-same-physical-active-"+d[3]
            with self.engine.begin() as c:c.execute(g.reservations.insert().values(**(foreign_values|dict(
                attempt_id=same,account=self.account,client_key=same,action_key=sha256(same.encode()).hexdigest()))))
            self.assertIsNone(self.rt.arm_sell(identity=d[0],symbol=d[3],attempt_id=d[1],writer_term=1,
                custody_snapshot_id=self.snapshots[d[3]],verified_fresh_quote=True))
            with self.engine.begin() as c:self.assertEqual(1,c.execute(g.reservations.delete().where(
                g.reservations.c.attempt_id==same)).rowcount)
        block_receipt(d[3])
        self.assertIsNone(self.rt.arm_sell(identity=d[0],symbol=d[3],attempt_id=d[1],writer_term=1,
            custody_snapshot_id=self.snapshots[d[3]],verified_fresh_quote=True))
        with self.engine.connect() as c:
            self.assertIsNone(c.execute(sa.select(g.dispatch_journal.c.attempt_id).where(g.dispatch_journal.c.attempt_id==d[1])).scalar_one_or_none())
        restore_receipt(d[3]);p=self.arm(d)
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.settle(d,3)
        with self.engine.connect() as c:
            row=c.execute(sa.select(g.reservations).where(g.reservations.c.attempt_id==foreign_attempt)).mappings().one()
            self.assertTrue(all(row[k]==v for k,v in foreign_values.items()))
            self.assertEqual("PENDING",c.execute(sa.select(g.receipts.c.state).where(g.receipts.c.digest==foreign_digest)).scalar_one())
        # Original locks must be real and remain held throughout the
        # original synchronous fake callback; no early release or authority.
        x=link(3);p=self.arm(x);entered=Event();release=Event()
        blocked=FakeTransport(entered=entered,release=release)
        with ThreadPoolExecutor(max_workers=1) as ex:
            outcome=ex.submit(self.rt.dispatch_sell_fake,p,blocked,verified_fresh_quote=True)
            try:
                self.assertTrue(entered.wait(3));self.assertFalse(outcome.done())
                checks=((g.writer,g._where(g.writer,dict(market=self.scope.market,account=self.account))),
                        (g.custody,g._where(g.custody,dict(market=self.scope.market,account=self.account,symbol=x[3]))),
                        (g.reservations,g.reservations.c.attempt_id==x[1]),
                        (g.actions,g.actions.c.action_key==x[0].action_key),
                        (g.attempts,g.attempts.c.attempt_id==x[1]))
                for table,where in checks:
                    try:
                        with self.engine.begin() as c:
                            c.execute(sa.select(table).where(where).with_for_update(nowait=True)).one()
                        self.fail("physical final-send lock was not retained: "+table.name)
                    except sa.exc.DBAPIError as err:
                        self.assertEqual("55P03",getattr(err.orig,"pgcode",None) or getattr(err.orig,"sqlstate",None))
            finally:release.set()
            self.assertEqual("FAKE_ACK_OBSERVED",outcome.result(timeout=3))
        self.assertEqual([x[1]],blocked.requests);self.settle(x,4)
        # Fresh actual native subscription authority removed after arm,
        # unchanged quote fence is still enforced, permit cannot be replayed.
        z=link(4);p=self.arm(z)
        self.assertTrue(self.s.gate.revoke_subscription(self.s.owner,z[3]))
        self.assertEqual("FINAL_NATIVE_QUOTE_FENCED",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        old_journals.append(z[1])
        healthy=[d[1],x[1]]
        for i in range(5,n):
            q=link(i);p=self.arm(q)
            self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
            self.settle(q,i+1);healthy.append(q[1])
        self.assertCountEqual(healthy,fake.requests+blocked.requests)
        self.assertEqual(len(healthy),len(set(fake.requests+blocked.requests)))
        with self.engine.connect() as c:
            self.assertCountEqual([("POSSIBLE_SEND",a) for a in old_journals],
                c.execute(sa.select(g.dispatch_journal.c.status,g.dispatch_journal.c.attempt_id).where(g.dispatch_journal.c.attempt_id.in_(old_journals))).all())
            self.assertEqual(0,c.execute(sa.select(sa.func.count()).select_from(g.receipts).where(
                g.receipts.c.attempt_id.in_(old_journals))).scalar_one())
            self.assertEqual([(10,Decimal(940 if self.scope.market=="KR" else 930))]*len(healthy),
                c.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).all())
        print("NATIVE_FINAL_SEND_NEGATIVE",dict(market=self.scope.market,n=n,fresh_pending=True,
            active_attempt_changed=True,prearm_restored=True,source_revoked=True,actual_pg_locks=5,foreign_scope_untouched=True,kr_second_active_denied=self.scope.market=='KR',
            retained_journals=3,healthy_orders=len(healthy),duplicate=0),flush=True)
    def case(self,market):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"])
        (self.setup_case if market=="KR" else self.setup_us)(n)
        try:self.exercise(n)
        finally:self.wire_end();self.cleanup_case()
    def test_kr_negative(self):self.case("KR")
    def test_us_negative(self):self.case("US")
