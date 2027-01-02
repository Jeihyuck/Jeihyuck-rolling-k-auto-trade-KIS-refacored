"""Follow-up isolated actual owner stop/superseding ticket/new minute/deadline controls.
No runtime changes or product. Reuses exact active continuation artifact.
"""
from datetime import datetime,timedelta
from dataclasses import replace
from decimal import Decimal
from threading import Event,Thread
from time import monotonic,sleep
from unittest.mock import patch
import os
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.decision_payload import encode
from trader.settlement.schema import applications,evidence
from test_kr_active_callback_continuation_0102 import ActiveReadingObservation,NAMES,TARGET,canonical

CASE=os.environ["KR_ACTIVE_CONTINUATION_EDGE"]
class ActiveReadingEdges(ActiveReadingObservation):
    def setUp(self):
        super().setUp()
        self.after_ready=Event();self.resume_release=Event();self.addCleanup(self.resume_release.set)
        self.notice=None;self.cash_guard=[];self.stop_result=None
    def read(self,scope,symbol,after):
        if self.phase=="paused" and symbol==TARGET and CASE=="new_minute":
            ticket=self.debt.ticket(symbol);self.assertIsNotNone(ticket);self.actual_tickets[symbol]=ticket
            rows=self.fetch(symbol,range(9,39),ticket)
            return self.Batch(self.scope,symbol,self.catalog._source,self.catalog._generation,after,rows,True,True)
        return super().read(scope,symbol,after)
    def evaluate_entry(self,claim):
        self.callback_calls.append(claim)
        if claim.item.event.symbol!=TARGET:return
        self.entry_calls+=1;self.target_claim=claim;self.enter.set()
        try:
            self.assertTrue(self.go.wait(15));h=self.h
            with self.cont.invocation(self.driver,claim) as slot:
                self.first=self.rt.reserve_verified_entry(claim,**(h.buy_args|{"gate":h.w.gate}))
                self.assertEqual("KR_NATIVE_SOURCE_DEBT_UNPROVEN",self.first.status);self.assertIsNotNone(slot.notice)
                self.notice=slot.notice;self.veto.set()
                start=monotonic();self.ready=self.cont.wait_once(slot,self.first);self.wait_ms=(monotonic()-start)*1000;self.resume_status=slot.result
                if CASE in ("stop","new_minute"):self.assertFalse(self.ready);return
                self.assertTrue(self.ready);self.after_ready.set();self.assertTrue(self.resume_release.wait(10))
                fresh=self.strict_new_quote()
                guard=self.cont.before_cash_dml
                def observed(c,*a,**kw):
                    self.cash_guard.append((self.cont._budget(slot),self.marker()["read_token"],self.notice.ticket.read_token))
                    got=guard(c,*a,**kw);self.cash_guard.append((got,self.cont._budget(slot)));return got
                original=self.rt._buy._reserve_kr_native_advisory;seen=[]
                def native(*a,**kw):seen.append(kw["quote"]);return original(*a,**kw)
                with patch.object(self.cont,"before_cash_dml",side_effect=observed),patch.object(self.rt._buy,"_reserve_kr_native_advisory",side_effect=native):
                    self.second=self.rt.reserve_verified_entry(claim,**(h.buy_args|{"gate":h.w.gate}))
                self.assertEqual([fresh],seen);self.assertEqual("KR_NATIVE_SOURCE_DEBT_UNPROVEN",self.second.status)
                if CASE=="superseded":
                    self.assertEqual(2,len(self.cash_guard));valid,actual,old=self.cash_guard[0]
                    self.assertTrue(valid);self.assertNotEqual(actual,old);self.assertEqual((False,True),self.cash_guard[1])
                else:self.assertEqual([],self.cash_guard)
        except BaseException as e:self.entry_error=repr(e);raise
        finally:self.finished.set()
    def settle_after_stop(self,s,selected):
        h=self.h;client=h.ack(selected.identity,s,selected.attempt_id,"0000000411");ds=[]
        for qty,amount in ((4,376),(10,940)):
            d=self.rt.receipts.receive_sell(identity=selected.identity,symbol=s,attempt_id=selected.attempt_id,client_key=client,
                broker_order_no="0000000411",book=h.native_book(s,"0000000411",10,qty,amount,94,submit_time=self.submit_clock(selected.attempt_id)))
            ds.append(d);self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        with h.engine.connect() as c:self.assertEqual([("SELL",10,Decimal(940))],c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all())
        return ds
    def fresh_original_balance_before_new_minute(self):
        # Fresh separate actual original fixture source, not assertion of
        # current KIS auth or restamping old retained custody/source evidence.
        from test_balance_poll import witness
        from trader.compact_core_v4.recovery_sources import CustodyRow
        from trader.compact_core_v4.balance_custody_evidence import account_balance_current
        h=self.h;g=h.g;scope=self.scope;stamp=h.t.now
        account=dict(market="KR",account=h.account)
        def collect(expect_current):
            with h.engine.begin() as c:
                writer=g._locked(c,g.writer,account,"term");self.assertEqual(1,writer["term"])
                poll=c.execute(sa.select(g.balance_poll_state).where(g.balance_poll_state.c.market=="KR",
                    g.balance_poll_state.c.account==h.account)).mappings().one()
                self.assertEqual(0,poll["failures"]);self.assertIsNone(poll["active_token"])
                rows={}
                for sym in h.symbols:
                    row=g._locked(c,g.custody,dict(**account,symbol=sym),"holding")
                    self.assertEqual((10,10,False),(row["holding"],row["orderable"],row["uncertain"]))
                    self.assertTrue(row["snapshot_id"].startswith("account-balance-"))
                    ident=replace(h.buy_ident,lifecycle_id="cycle-"+sym,action="SELL:HARD_STOP_FULL_EXIT")
                    observed=datetime.fromisoformat(row["account_source_proof"]["observed"])
                    self.assertIs(account_balance_current(row,scope,ident,1,lambda:h.t.now,conn=c,gateway=g),expect_current)
                    if expect_current:self.assertEqual(stamp,observed)
                    else:self.assertGreaterEqual(stamp-observed,timedelta(seconds=30))
                    self.assertEqual((poll["verified_token"],poll["verified_source_digest"]),
                        (row["account_source_proof"]["source_token"],row["account_source_proof"]["source_digest"]))
                    rows[sym]=dict(snapshot=row["snapshot_id"],observed=observed.isoformat(),qty=row["holding"],
                        orderable=row["orderable"],revision=row["revision"])
                return (poll["verified_token"],poll["verified_source_digest"],rows)
        old=collect(False);reads=[]
        # Exact original fixture held geometry, newly read at current synthetic
        # source phase through its actual runtime account poll/custody path.
        def fresh(scope_arg):
            self.assertEqual(scope,scope_arg);self.assertEqual(stamp,h.t.now)
            val=witness(scope,h.account,stamp,tuple(CustodyRow(sym,10,10) for sym in h.symbols))
            reads.append(val);return val
        result=self.rt.refresh_pb1_balance_source(read_balance=fresh)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status);self.assertEqual(1,len(reads))
        snaps=dict(result.snapshots);self.assertEqual(set(h.symbols),set(snaps))
        self.assertEqual({sym:"CUSTODY_REFRESHED_NO_ORDER_AUTHORITY" for sym in h.symbols},dict(result.outcomes))
        self.assertEqual(frozenset(h.symbols),self.rt._workset.pb1_holdings)
        h.snaps=snaps
        new=collect(True);self.assertNotEqual(old[0],new[0]);self.assertNotEqual(old[1],new[1])
        self.assertEqual(snaps,{sym:r["snapshot"] for sym,r in new[2].items()})
        self.assertTrue(all(old[2][sym]["snapshot"]!=new[2][sym]["snapshot"] and
            (old[2][sym]["qty"],old[2][sym]["orderable"])==(new[2][sym]["qty"],new[2][sym]["orderable"]) for sym in h.symbols))
        self.balance_refresh_evidence=dict(old_current=False,new_current=True,actual_fixture_reads=1,
            old_source_age_sec=min((stamp-datetime.fromisoformat(x["observed"])).total_seconds() for x in old[2].values()),
            new_observed=stamp.isoformat(),new_token_and_digest=True,held_unchanged=True,source_auth=False)
    def test_actual_edges(self):
        self.assertIn(CASE,("stop","new_minute","superseded","expired"))
        self.exact_unique_target();self.assertTrue(self.driver.start());self.assertTrue(self.enter.wait(15))
        self.until(lambda:all(self.source.health()[s]["offered"]==1 and not self.source.health()[s]["active"] for s in NAMES),seconds=20)
        claim=self.target_claim;witness=self.debt.snapshot_claim(claim);self.assertIsNotNone(witness)
        if CASE=="new_minute":
            self.set_now(self.open+timedelta(minutes=38,seconds=59));self.fresh_original_balance_before_new_minute()
            self.healthy_hold();self.fresh_candidate_quote()
            self.advance("paused",6.,after_seconds=61,anchor_seconds=60.05)
        else:
            self.set_now(self.open+timedelta(minutes=38,seconds=13));self.healthy_hold();self.fresh_candidate_quote()
            self.advance("paused",6.,after_seconds=15,anchor_seconds=13.05)
        self.assertTrue(self.source_pause.wait(15));stop_thread=None
        try:
            self.fresh_candidate_quote();self.go.set();self.assertTrue(self.veto.wait(15),self.entry_error);self.assertIsNone(self.entry_error)
            self.assert_original_claim();s,selected,sibling_ms=self.hard_sibling();self.assertEqual("READING",self.marker()["state"])
            if CASE=="stop":
                # Actual old ENTRY callback must still be waiting when stop begins.
                self.assertFalse(self.finished.is_set());self.assertLess(monotonic(),self.notice.mono_cutoff)
                def stop():self.stop_result=self.driver.stop(timeout=8)
                stop_thread=Thread(target=stop);stop_thread.start();self.until(lambda:self.driver._stop.is_set(),seconds=3)
        finally:self.source_release.set()
        if CASE=="stop":
            stop_thread.join(10);self.assertFalse(stop_thread.is_alive());self.assertEqual("STOPPED",self.stop_result.status)
            self.assertTrue(self.finished.is_set());self.assertIsNone(self.entry_error);self.assertFalse(self.ready)
            self.assertEqual("READING",self.marker()["state"]);self.assert_original_claim()
            sell=self.settle_after_stop(s,selected)
        elif CASE=="new_minute":
            self.assertTrue(self.finished.wait(15),self.entry_error);self.assertIsNone(self.entry_error);self.assertFalse(self.ready)
            self.until(lambda:self.marker()["state"]=="CURRENT" and self.marker()["revision"]==39 and not self.source.health()[TARGET]["active"],seconds=15)
            rows=[r for r in self.live_entry_rows() if r["symbol"]==TARGET]
            self.assertEqual(2,len(rows));old=[r for r in rows if r["identity"]==claim.identity][0];new=[r for r in rows if r["identity"]!=claim.identity][0]
            self.assertEqual(("CLAIMED",claim.token,claim.term), (old["state"],old["token"],old["term"]));self.assertEqual("PENDING",new["state"])
            self.assertNotEqual(old["digest"],new["digest"]);self.assert_original_claim();sell=self.settle_sibling(s,selected)
        else:
            self.assertTrue(self.after_ready.wait(15),self.entry_error)
            self.until(lambda:all(self.source.health()[v]["calls"]==2 and not self.source.health()[v]["active"] for v in NAMES),seconds=15)
            old=self.notice.ticket.read_token
            if CASE=="superseded":
                self.advance("coherent",12.,after_seconds=16,anchor_seconds=14.05)
                self.until(lambda:self.marker()["state"]=="CURRENT" and self.marker()["read_token"]!=old and not self.source.health()[TARGET]["active"],seconds=15)
                self.assertEqual(witness,self.debt.snapshot_claim(claim));self.assertLess(monotonic(),self.notice.mono_cutoff)
            else:
                while monotonic()<=self.notice.mono_cutoff:sleep(.005)
            self.resume_release.set();self.assertTrue(self.finished.wait(15),self.entry_error);self.assertIsNone(self.entry_error)
            self.assert_original_claim();sell=self.settle_sibling(s,selected)
        if CASE!="stop":self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        for d in sell:self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        self.assertEqual([],self.h.buy_fake.requests);self.assertEqual(1,self.entry_calls);self.assertEqual(1,self.h.count(applications));self.assertEqual(2,self.h.count(evidence))
        print("KR_ACTIVE_CALLBACK_EDGE "+canonical(dict(case=CASE,holds=self.load,ready=self.ready,resume_status=self.resume_status,
            second=None if self.second is None else self.second.status,target_fake=0,sibling_fake=1,sibling_gross=940,sibling_ms=sibling_ms,
            wait_ms=self.wait_ms,marker_state=self.marker()["state"],marker_revision=self.marker()["revision"],callback_invocations=self.entry_calls,
            source_auth=False,actual_orders=0,production_continuation=False,
            balance_refresh=getattr(self,"balance_refresh_evidence",None))))
