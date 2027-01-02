"""Exact original held owner/driver vs selected three-guard union.
Actual original fake-native minute GET+parser, current native fake BUY and
ordinary protection SELL, historical receipt application after old stop.
No source/process/broker auth or operating authority."""
from datetime import datetime,timedelta
from decimal import Decimal
from hashlib import sha256
from threading import Lock
from time import monotonic
import json,os
import sqlalchemy as sa
import test_owned_kr_session_driver as k
from test_kr_owner_source_mixed_version_baseline_0102 import ActualOwnerSourceBaseline,MODE,NAMES,TARGET,canonical
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.decision_payload import encode
from trader.settlement.schema import applications,evidence

ARM=os.environ["KR_OWNER_UNION_ARM"];CASE=os.environ["KR_OWNER_UNION_CASE"]
class ActualThreeGuardUnion(ActualOwnerSourceBaseline):
    def setUp(self):
        super().setUp();self.assertEqual("normal",MODE)
        self.assertIn(ARM,("old","union"));self.assertIn(CASE,("full","handoff"))
        self.guard_fixture=None;self.error=None;self.target_fake=None;self.target_claim=None
        if ARM=="union":
            from trader.compact_core_v4.native_source_owner_fence_diagnostic import _SourceOwnerFenceFixture
            from trader.compact_core_v4.native_advisory_owner_guard_diagnostic import _NativeAdvisoryOwnerFixture
            from trader.compact_core_v4.native_driver_lease_diagnostic import _NativeDriverLeaseFixture
            self.driver._enable_source_owner_fixture(_SourceOwnerFenceFixture(self.driver))
            self.old_bridge._enable_native_advisory_owner_fixture(_NativeAdvisoryOwnerFixture(self.old_bridge))
            self.guard_fixture=_NativeDriverLeaseFixture(self.driver);self.guard_fixture.install()
            self.driver._enable_driver_lease_fixture(self.guard_fixture)
        self.sql_lock=Lock();self.sql={};self.guard_sql={}
        def trace(conn,cursor,statement,params,ctx,many):
            st=statement.upper()
            with self.sql_lock:
                verb=st.lstrip().split(None,1)[0]
                self.sql[verb]=self.sql.get(verb,0)+1
                label=None
                if "CC_V4_ISO_WS_OWNER" in st and "JOIN CC_V4_ISO_WS_CREDENTIAL" in st:label="source_join"
                elif "FOR SHARE NOWAIT" in st and "CC_V4_ISO_WS_CREDENTIAL" in st:label="claim_credential_share"
                elif "FOR SHARE NOWAIT" in st and "CC_V4_ISO_WS_OWNER" in st:label="claim_owner_share"
                elif "CC_V4_ISO_DRIVER_LEASE_DIAG" in st:label="marker"
                if label:self.guard_sql[label]=self.guard_sql.get(label,0)+1
        sa.event.listen(self.h.engine,"before_cursor_execute",trace);self.addCleanup(lambda:sa.event.remove(self.h.engine,"before_cursor_execute",trace))
    def evaluate_entry(self,claim):
        if CASE=="handoff":return super().evaluate_entry(claim)
        sym=claim.item.event.symbol
        self.callbacks.append(dict(symbol=sym,identity=claim.identity,digest=encode(claim.item)[1],
            local=self.old_gate.is_current(self.old.owner),durable=self.durable(self.old),
            owner_term=self.old.owner.term,actual_order=0))
        if sym!=TARGET:return
        self.target_claim=claim
        try:
            self.assertTrue(self.old_gate.is_current(self.old.owner));self.assertTrue(self.durable(self.old))
            h=self.h;self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",
                self.rt.reserve_verified_entry(claim,**(h.buy_args|{"gate":h.w.gate})).status)
            permit=self.rt.arm_buy(**h.buy_arm);self.assertIsNotNone(permit)
            self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(permit,h.buy_fake,
                verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_buy_fake(permit,h.buy_fake,
                verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
            self.target_fake=monotonic()
        except BaseException as exc:self.error=repr(exc);raise
        finally:self.target_seen.set();self.peer_release.set()
    def assert_marker(self,state):
        if self.guard_fixture is None:return
        m=self.guard_fixture.markers
        with self.h.engine.connect() as db:
            r=db.execute(sa.select(m.c.state,m.c.retired_reason).where(m.c.nonce==self.guard_fixture.nonce)).one()
        self.assertEqual((state,None if state=="ACTIVE" else "JOINED_PHYSICAL_CLOSED"),tuple(r))
    def complete_same_input(self):
        h=self.h;start=monotonic()
        self.assertEqual((0,)*9,self.roots());self.assertTrue(self.driver.start());self.assertTrue(self.paused.wait(15))
        self.assert_marker("ACTIVE");self.assertTrue(self.durable(self.old))
        self.healthy_holds();hold_ms=[(h.ended[(1,s)]-h.starts[s])*1000 for s in h.symbols]
        self.assertFalse(self.release.is_set());self.assertEqual([],self.callbacks)
        sibling=h.symbols[0];h.wave=2;self.set_now(h.t.now+timedelta(seconds=1))
        h.push(sibling,94)
        h.until(lambda:len(h.fake.requests)==1 and any(r[0]==2 and r[1]==sibling and r[3].qty==10 for r in h.results),seconds=15)
        selected=next(r[3] for r in h.results if r[0]==2 and r[1]==sibling and r[3].qty==10)
        sibling_ms=(h.ended[(2,sibling)]-h.starts[sibling])*1000
        self.assertTrue(self.source.health()[TARGET]["active"]);self.assertFalse(self.release.is_set())
        self.assertEqual([],self.callbacks);self.assertEqual([],h.buy_fake.requests)
        h.push(TARGET,25,bid=24,ask=25,vwap=19)
        def fresh():
            q=h.w.gate.read(self.scope,TARGET,now=h.t.now,max_source_age=timedelta(seconds=3),max_observed_age=timedelta(seconds=3),require_two_sided=True)
            return q if q is not None and q.event.observed_at==h.t.now else None
        h.until(lambda:fresh() is not None)
        quote=fresh();self.assertEqual((Decimal(25),Decimal(24),Decimal(25),Decimal(19)),(quote.last,quote.bid,quote.ask,quote.native_weighted_average))
        release_at=monotonic();self.release.set();self.assertTrue(self.target_seen.wait(15),self.error)
        self.assertIsNone(self.error);self.assertIsNotNone(self.target_fake)
        self.assertEqual(["a"],h.buy_fake.requests)
        h.until(lambda:all(r["offered"]==1 and not r["active"] for r in self.source.health().values()) and len(self.callbacks)==2,seconds=20)
        rows=self.entry_rows();self.assertEqual(8,len(rows));self.assertEqual((TARGET,"DONE"),(rows[0]["symbol"],rows[0]["state"]))
        self.assertEqual(1,sum(r["state"]=="CLAIMED" for r in rows));self.assertEqual(6,sum(r["state"]=="PENDING" for r in rows))
        self.assertEqual(TARGET,self.callbacks[0]["symbol"]);self.assertTrue(all(x["local"] and x["durable"] for x in self.callbacks))
        self.assertEqual(0,h.count(applications));self.assertEqual(0,h.count(evidence))
        self.assertEqual(2,h.count(h.g.dispatch_journal))
        stop_at=monotonic();self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        stop_ms=(monotonic()-stop_at)*1000
        self.assertTrue(self.old.transport.closed);self.assertTrue(all(not t.is_alive() for t in self.driver._threads.values()))
        self.assertFalse(self.durable(self.old));self.assertFalse(self.old_gate.is_current(self.old.owner));self.assert_marker("RETIRED")
        self.new_rt=self.independent_runtime();self.newer=self.independent_owner(self.new_rt,expected="RECONNECTED")
        self.assertTrue(self.durable(self.newer.s));self.assertEqual(2,self.newer.s.owner.term)
        self.set_now(h.t.now+timedelta(seconds=1))
        peer=h.symbols[1];self.newer.socket.incoming.append(k.packet(self.scope,peer,h.t.now-timedelta(seconds=1),100))
        self.newer.t+=.1
        self.assertEqual(1,self.newer.bridge.receive_step(received_at=h.t.now,now_mono=self.newer.t).queued)
        nq=self.newer.gate.read(self.scope,peer,now=h.t.now,max_source_age=timedelta(seconds=3),max_observed_age=timedelta(seconds=3),require_two_sided=True)
        self.assertIsNotNone(nq);self.assertEqual(Decimal(100),nq.last);self.assertEqual(self.newer.s.owner.generation,nq.event.generation)
        # Historical original order receipt proof after old exact stop and
        # independent live new owner: no current old quote or source needed.
        sell_client=h.ack(selected.identity,sibling,selected.attempt_id,"0000000411")
        buy_client=h.ack(h.buy_ident,TARGET,"a","0000000412",buy=True)
        with h.engine.connect() as db:
            journals={r["attempt_id"]:dict(r) for r in db.execute(sa.select(h.g.dispatch_journal)).mappings()}
        self.assertEqual({selected.attempt_id,"a"},set(journals))
        digests=[]
        for side,symbol,ident,attempt,client,broker,values in (
            ("SELL",sibling,selected.identity,selected.attempt_id,sell_client,"0000000411",((4,376,94),(10,940,94))),
            ("BUY",TARGET,h.buy_ident,"a",buy_client,"0000000412",((1,24,24),(2,49,24)))):
            buy=side=="BUY";receipt=self.rt.receipts;receive=receipt.receive_buy if buy else receipt.receive_sell
            drain=receipt.drain_buy if buy else receipt.drain_sell
            submitted=datetime.fromisoformat(journals[attempt]["kr_native_intent"]["submitted_at"])
            for qty,amount,avg in values:
                book=h.native_book(symbol,broker,2 if buy else 10,qty,amount,avg,buy=buy,limit_price=25 if buy else None,submit_time=submitted)
                d=receive(identity=ident,symbol=symbol,attempt_id=attempt,client_key=client,broker_order_no=broker,book=book)
                self.assertEqual("APPLIED",drain(d));self.assertEqual("APPLIED",drain(d));digests.append(d)
        self.assertEqual(4,len(set(digests)))
        with h.engine.connect() as db:
            econ=sorted((side,qty,str(amount)) for side,qty,amount in db.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)))
            self.assertEqual([("BUY",2,Decimal(49)),("SELL",10,Decimal(940))],[(s,q,Decimal(a)) for s,q,a in econ])
            custody={s:q for s,q in db.execute(sa.select(h.g.custody.c.symbol,h.g.custody.c.holding).where(
                h.g.custody.c.market=="KR",h.g.custody.c.account==h.account))}
            self.assertEqual(0,custody[sibling]);self.assertEqual(2,custody[TARGET])
            self.assertTrue(all(custody[s]==10 for s in h.symbols if s!=sibling))
            self.assertTrue(db.execute(sa.select(h.buy.cash.c.uncertain).where(h.buy.cash.c.market=="KR")).scalar_one())
        self.assertEqual(2,h.count(applications));self.assertEqual(4,h.count(evidence));self.assertEqual(4,h.count(h.g.receipts))
        self.assertEqual(rows,self.entry_rows());self.assertTrue(self.durable(self.newer.s))
        self.assertTrue(self.newer.s.stop());self.assertFalse(self.durable(self.newer.s));self.assertEqual([],self.errors)
        return dict(whole_ms=(monotonic()-start)*1000,old_hold_max_ms=max(hold_ms),old_sibling_quote_to_callback_return_ms=sibling_ms,old_sibling_quote_to_postfake_ms=h.signal_ms[0],
            source_release_to_buy_postfake_ms=(self.target_fake-release_at)*1000,stop_ms=stop_ms,
            source_count=len(self.http),raw=sorted((x["symbol"],x["raw_sha"],x["market_observed"]) for x in self.http),
            entries=[r["state"] for r in rows],economics=econ,held_custody=sorted((s,custody[s]) for s in (*h.symbols,TARGET)),
            old_current_after_stop=False,new_owner_term=2,new_source_quote=True,old_historical_receipts=4,duplicate_replay=4,
            old_native_buy_fake=1,old_native_sell_fake=1,new_native_fake=0)
    def new_healthy_sell(self,s):
        result=super().new_healthy_sell(s);self.new_sell_ms=result;return result
    def test_actual_three_guard_union(self):
        h=self.h
        if CASE=="full":result=self.complete_same_input()
        else:
            began=monotonic();super().test_actual_old_owner_source_boundaries();self.assert_marker("RETIRED")
            self.assertTrue(all(not t.is_alive() for t in self.driver._threads.values()))
            result=dict(whole_ms=(monotonic()-began)*1000,old_hold_max_ms=max((h.ended[(1,s)]-h.starts[s])*1000 for s in h.symbols),
                new_reserve_to_fake_ms=self.new_sell_ms,source_count=len(self.http),
                raw=sorted((x["symbol"],x["raw_sha"],x["market_observed"]) for x in self.http),
                entries=[r["state"] for r in self.entry_rows()],old_native_buy_fake=0,old_native_sell_fake=0,new_native_fake=1,
                new_owner_term=2,economics=[("SELL",10,"940")])
        self.assertEqual(16,len(self.http));self.assertEqual(16,len({x["id"] for x in self.http}))
        with self.sql_lock:sql=dict(self.sql);guards=dict(self.guard_sql)
        if ARM=="union":
            self.assertGreater(guards.get("source_join",0),0);self.assertGreaterEqual(guards.get("claim_credential_share",0),self.load)
            self.assertEqual(guards["claim_credential_share"],guards["claim_owner_share"]);self.assertGreater(guards.get("marker",0),0)
        else:self.assertEqual({},guards)
        comparable=dict(raw=result.pop("raw"),entries=sorted(result["entries"]),economics=result["economics"],
            custody=result.get("held_custody"),source_count=result["source_count"],
            fake=[result[k] for k in ("old_native_buy_fake","old_native_sell_fake","new_native_fake")])
        # UUID/physical host clocks intentionally not part of comparable input.
        print("KR_OWNER_THREE_GUARD_UNION "+canonical(dict(arm=ARM,case=CASE,holds=self.load,candidates=len(NAMES),
            comparable_sha=sha256(canonical(comparable).encode()).hexdigest(),comparable=comparable,metrics=result,
            sql=sql,guard_sql=guards,actual_orders=0,source_auth=False,production=False,entry_atomic_claim=False)))
