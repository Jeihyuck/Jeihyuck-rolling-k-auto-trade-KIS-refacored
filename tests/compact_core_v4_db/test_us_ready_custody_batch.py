"""Actual isolated PG ready US balance install safety (no real order)."""
from datetime import timedelta
from unittest import TestCase
from unittest.mock import patch
import os
from time import monotonic

import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.custody_refresh import IsolatedCustodyRefresh
import test_us_prepared_lifecycle as prepared_fixture
from test_balance_poll import witness
from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture


@__import__("unittest").skipUnless(os.getenv("CC_V4_ISOLATED_PG")=="1","actual PG only")
class ReadyCustodyBatchSafety(TestCase):
    def setUp(self):
        self.n=int(os.getenv("CC_V4_CUSTODY_PROFILE_LOAD","5"))
        self.f=prepared_fixture.PreparedLifecycle("test_full_lifecycle_"+str(self.n))
        self.f.setUp();self.f.prepare(self.n)
        self.rt=self.f.runtime;self.g=self.f.g;self.c=self.rt._custody_refresh
        self.scope=self.f.us;self.symbols=self.f.held;self.calls=0
        self.before=self.rows()
        self.assertEqual(self.n,len(self.before))

    def tearDown(self):self.f.tearDown()

    def rows(self):
        table=self.g.custody
        with self.g.engine.connect() as db:
            return {r["symbol"]:dict(r) for r in db.execute(sa.select(table).where(table.c.market=="US",
                table.c.account==self.f.account,table.c.symbol.in_(self.f.held))).mappings()}

    def source(self,scope,*,mod=None,callback=None):
        self.calls+=1
        if callback is not None:callback()
        rows=tuple(CustodyRow(s,10,10) for s in self.symbols)
        if mod is not None:rows=mod(rows)
        return witness(scope,self.f.account,self.f.now,rows)

    def no_orders(self):
        self.assertEqual(0,self.f.count(self.g.reservations))
        self.assertEqual(0,self.f.count(self.g.dispatch_journal))

    def test_healthy_all_once_and_exact_source(self):
        real=self.c._ready_account_batch;groups=[]
        def spy(**kw):
            result=real(**kw);groups.append((len(kw["plans"]),result is not None));return result
        with patch.object(self.c,"_ready_account_batch",side_effect=spy):
            result=self.rt.refresh_pb1_balance_source(read_balance=self.source)
        self.assertEqual(1,self.calls);self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
        self.assertEqual(self.n,len(result.snapshots));self.assertTrue(groups)
        self.assertTrue(any(ok for _,ok in groups))
        rows=self.rows()
        for symbol,snap in result.snapshots:
            r=rows[symbol];self.assertEqual(self.before[symbol]["revision"]+1,r["revision"])
            self.assertEqual(snap,r["snapshot_id"]);proof=r["account_source_proof"]
            self.assertEqual(result.source_token,proof["source_token"])
            self.assertEqual(symbol,proof["symbol"])
            self.assertEqual(10,r["holding"])
        self.no_orders()

    def test_independent_owner_revision_mismatch_and_healthy(self):
        a,b,c,d=self.symbols[:4];t=self.g.custody;binding=self.g.binding
        def changed():
            with self.g.engine.begin() as db:
                db.execute(binding.update().where(binding.c.market=="US",binding.c.account==self.f.account,binding.c.symbol==a).values(lifecycle="wrong"))
                db.execute(t.update().where(t.c.market=="US",t.c.account==self.f.account,t.c.symbol==b).values(revision=self.before[b]["revision"]+1))
        result=self.rt.refresh_pb1_balance_source(read_balance=lambda scope:self.source(scope,callback=changed,
            mod=lambda rows:tuple(CustodyRow(x.symbol,11,11) if x.symbol==c else x for x in rows)))
        statuses=dict(result.outcomes)
        self.assertEqual("BALANCE_OWNER_UNPROVEN",statuses[a])
        self.assertEqual("STALE_REFRESH_REVISION",statuses[b])
        self.assertEqual("BROKER_LEDGER_HOLDING_MISMATCH",statuses[c])
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",statuses[d])
        rows=self.rows();self.assertEqual(self.before[a]["snapshot_id"],rows[a]["snapshot_id"])
        self.assertEqual(self.before[b]["snapshot_id"],rows[b]["snapshot_id"])
        self.assertTrue(rows[c]["uncertain"]);self.assertEqual(10,rows[c]["holding"])
        self.assertEqual(self.before[d]["revision"]+1,rows[d]["revision"]);self.assertEqual(1,self.calls)
        self.no_orders()

    def test_source_expiry_after_first_write_rolls_back_group(self):
        real=self.c._apply_locked;seen=[];old_now=self.f.now
        def late(*a,**kw):
            result=real(*a,**kw)
            if kw.get("_batch_urgent") is not None and not seen:
                seen.append(result);self.f.now=old_now+timedelta(seconds=31)
            return result
        with patch.object(self.c,"_apply_locked",side_effect=late):
            result=self.rt.refresh_pb1_balance_source(read_balance=self.source)
        self.assertTrue(seen);self.assertEqual(1,self.calls);self.assertEqual({},dict(result.snapshots))
        self.assertEqual(self.before,self.rows());self.assertEqual({"BALANCE_REFRESH_EVIDENCE_EXPIRED"},set(dict(result.outcomes).values()))
        self.no_orders()

    def test_writer_nowait_fallback_no_extra_source(self):
        real=self.c._ready_account_batch;attempts=[]
        def spy(**kw):
            if attempts:return real(**kw)
            with self.g.engine.begin() as other:
                other.execute(sa.select(self.g.writer).where(self.g.writer.c.market=="US",self.g.writer.c.account==self.f.account).with_for_update()).all()
                start=monotonic();result=real(**kw);attempts.append(monotonic()-start)
                self.assertIsNone(result);self.assertEqual(self.before,self.rows())
            return result
        with patch.object(self.c,"_ready_account_batch",side_effect=spy):
            result=self.rt.refresh_pb1_balance_source(read_balance=self.source)
        self.assertTrue(attempts);self.assertEqual(self.n,len(result.snapshots));self.assertEqual(1,self.calls)
        self.no_orders()

    def test_real_statement_timeout_rolls_back_before_independent_retry(self):
        real_apply=self.c._apply_locked;real_batch=self.c._ready_account_batch;fault=[];rollback=[]
        def slow(conn,*a,**kw):
            out=real_apply(conn,*a,**kw)
            if kw.get("_batch_urgent") is not None and not fault:
                fault.append(out);conn.exec_driver_sql("SELECT pg_sleep(0.08)")
            return out
        def spy(**kw):
            result=real_batch(**kw)
            if fault and not rollback:
                self.assertIsNone(result);self.assertEqual(self.before,self.rows());rollback.append(True)
            return result
        with patch.object(self.c,"_apply_locked",side_effect=slow),patch.object(self.c,"_ready_account_batch",side_effect=spy):
            result=self.rt.refresh_pb1_balance_source(read_balance=self.source)
        self.assertTrue(rollback);self.assertEqual(1,self.calls);self.assertEqual(self.n,len(result.snapshots));self.no_orders()

    def test_urgent_actual_native_claim_after_update_and_fake_once(self):
        symbol=self.symbols[0]
        _,args=hard_fixture(self.scope,93,symbol=symbol,cycle="cycle-"+symbol)
        args.pop("now");args["holdings"]=self.f.holdings()
        quote=self.f.native_quote(symbol,93)
        real_apply=self.c._apply_locked;real_batch=self.c._ready_account_batch;urgent=[];rollback=[]
        def interrupt(*a,**kw):
            out=real_apply(*a,**kw)
            if kw.get("_batch_urgent") is not None and not urgent:
                result=self.rt.claim_urgent_hard_stop(quote,term=1,**args)
                self.assertEqual("CLAIMED_URGENT_HARD_STOP",result.status)
                urgent.append(result.claim)
            return out
        def spy(**kw):
            result=real_batch(**kw)
            if urgent and not rollback:
                self.assertIsNone(result);self.assertEqual(self.before,self.rows());rollback.append(True)
            return result
        with patch.object(self.c,"_apply_locked",side_effect=interrupt),patch.object(self.c,"_ready_account_batch",side_effect=spy):
            refresh=self.rt.refresh_pb1_balance_source(read_balance=self.source)
        self.assertTrue(rollback);self.assertEqual(1,self.calls)
        snap=dict(refresh.snapshots)[symbol];identity=SemanticActionIdentity("practice",self.f.account,"US",self.scope.epoch,
            "US_STANDARD","cycle-"+symbol,"SELL:HARD_STOP_FULL_EXIT",self.scope.trading_date)
        reserve=self.rt.reserve_hard_stop(urgent[0],**args,identity=identity,attempt_id="urgent",
            client_order_key="urgent",writer_term=1,custody_snapshot_id=snap,verified_fresh_custody=True)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",reserve.status)
        permit=self.rt.arm_sell(identity=identity,symbol=symbol,attempt_id="urgent",writer_term=1,
            custody_snapshot_id=snap,verified_fresh_quote=True)
        transport=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(permit,transport,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,transport,verified_fresh_quote=True))
        self.assertEqual(1,self.f.count(self.g.dispatch_journal))

    def test_original_source_superseded_between_ready_groups(self):
        real=self.c._ready_account_batch;groups=[]
        def supersede(**kw):
            if len(groups)==1:
                fresh=self.rt.poll_balance_source(read_balance=self.source)
                self.assertEqual("BALANCE_SOURCE_VERIFIED",fresh.status)
            result=real(**kw);groups.append(result);return result
        with patch.object(self.c,"_ready_account_batch",side_effect=supersede):
            result=self.rt.refresh_pb1_balance_source(read_balance=self.source)
        # For a five-symbol roster the second group is one independent row;
        # this dedicated case only applies when a second full ready batch exists.
        if self.n==5:
            self.assertEqual(1,self.calls);self.assertEqual(5,len(result.snapshots))
        else:
            self.assertEqual(2,self.calls)
            statuses=dict(result.outcomes)
            self.assertTrue(all(statuses[s]=="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY" for s in self.symbols[:4]))
            self.assertTrue(all(statuses[s]=="BALANCE_SOURCE_SUPERSEDED" for s in self.symbols[4:]))
        self.no_orders()
