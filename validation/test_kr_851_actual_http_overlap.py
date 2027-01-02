"""Validation-only detached #851 actual source records from original fake HTTP producer."""
from datetime import datetime
from pathlib import Path
import json,os,time,unittest
import sqlalchemy as sa

import test_owned_native_minute_entry as fixture
from trader.compact_core_v4.decision_payload import encode
from trader.compact_core_v4.decision_events import Lane
from trader.settlement.schema import applications,evidence

class ActualProducerOwnedMinute(fixture.OwnedNativeMinuteCandidate):
    def evaluate_entry(self,claim):
        # Exact current source worker callback only; never reserve/arm/send.
        self.callback_calls.append(claim)
        self.assertEqual("005930",claim.item.event.symbol)

    def record(self,cap,row,seq):
        self.assertEqual("005930",cap["code"])
        return self.Record(json.dumps(row,sort_keys=True),seq,datetime.fromisoformat(cap["receipt_observed_at"]),True)

    def set_clock(self,cap,step):
        now=datetime.fromisoformat(cap["receipt_observed_at"])
        self.h.t.now=now;self.h.w.now=now;self.clock[0]=step

    def durable(self):
        e=self.rt._inbox.events
        with self.rt._gateway.engine.connect() as db:
            return list(db.execute(sa.select(e).where(e.c.lane_key==self.rt._inbox.key(self.scope,Lane.ENTRY),e.c.symbol==self.symbol)).mappings())

    def test_actual_http_overlap(self):
        mode=os.environ["KR_OWNED_MINUTE_MODE"];self.assertIn(mode,("coherent","correction"))
        raw=json.loads(Path(os.environ["KR_MINUTE_CAPTURE"]).read_text())
        self.assertEqual("KR_SYNTHETIC_ACTUAL_HTTP_MINUTE_CHRONOLOGY",raw["kind"])
        self.assertFalse(raw["actual_auth"]);self.assertEqual(0,raw["real_orders"])
        caps=raw["captures"]
        self.setup_market("KR")
        self.assertEqual(self.scope.account,raw["account"])
        self.assertEqual(self.scope.trading_date.strftime("%Y%m%d"),raw["day"])
        self.assertEqual("005930",self.symbol)
        first,second=caps[self.symbol+"-initial-a"],caps[self.symbol+"-initial-b"]
        self.original=tuple(self.record(cap,row,i) for i,(cap,row) in enumerate(
            [(first,r) for r in first["canonical_rows"]]+[(second,r) for r in second["canonical_rows"]]))
        self.assertEqual(38,len(self.original))
        self.block=False;self.release.set();self.override=None
        self.set_clock(second,0)
        self.assertTrue(self.driver.start())
        self.until(lambda:len(self.callback_calls)==1)
        self.until(lambda:self.health_state()["completed_count"]==38 and self.health_state()["calls"]==1)
        claim=self.callback_calls[0]
        self.assertEqual(self.original[-1].original_observed_at,claim.item.event.observed_at)
        self.assertEqual(38,claim.item.window.count)
        prior=self.durable();self.assertEqual(1,len(prior));self.assertEqual("CLAIMED",prior[0]["state"])
        self.assertTrue(self.source._valid_entry(self.symbol,claim.identity,encode(claim.item)[1]))
        # Exact old retained record replay is DUPLICATE/known no new completion.
        coherent=caps[self.symbol+"-coherent"]
        self.override=lambda after:self.batch(after,(self.original[-1],))
        self.set_clock(coherent,6)
        self.until(lambda:self.health_state()["calls"]==2 and self.health_state()["status"]=="MINUTE_NO_NEW_COMPLETION")
        self.assertFalse(self.health_state()["rebuild_required"]);self.assertEqual(prior,self.durable())
        # Actual new HTTP observation has its own original response clock;
        # same unchanged native economic bar differs as CompletedBar.
        selected=coherent if mode=="coherent" else caps[self.symbol+"-correction-a"]
        newer=self.record(selected,selected["canonical_rows"][0],38)
        self.assertGreater(newer.original_observed_at,self.original[-1].original_observed_at)
        self.override=lambda after:self.batch(after,(newer,))
        self.set_clock(selected,12)
        self.until(lambda:self.health_state()["calls"]==3 and self.health_state()["rebuild_required"])
        self.assertEqual("MINUTE_REBUILD_REQUIRED",self.health_state()["status"])
        self.assertFalse(self.source._valid_entry(self.symbol,claim.identity,encode(claim.item)[1]))
        self.assertEqual(prior,self.durable());self.assertEqual(1,len(self.callback_calls))
        later=caps[self.symbol+"-next-after-conflict"]
        later_record=self.record(later,later["canonical_rows"][0],39)
        self.override=lambda after:self.batch(after,(later_record,))
        self.set_clock(later,18)
        time.sleep(.2)
        self.assertEqual(3,self.health_state()["calls"]) # existing local block remains
        self.assertEqual(prior,self.durable())
        self.assertEqual([],self.h.fake.requests);self.assertEqual([],self.h.buy_fake.requests)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        # Private startup reconstruction kernel, NO started/forged new owner,
        # no flush/entry callback. Exact original durable event digest retained.
        # Actual revised latest row with its own original response clock
        # cannot reconstruct old economic decision evidence.
        corrected=caps[self.symbol+"-correction-a"]
        changed=self.record(corrected,corrected["canonical_rows"][0],37)
        def reconstruction(rows):
            source=self.Source(runtime=self.rt,read_minutes=self.read,evaluate_entry=self.evaluate_entry,clock=lambda:self.clock[0],interval=5)
            st=source._states[self.symbol]
            batch=self.batch(None,rows)
            status,bars=source._make_bars(st,self.symbol,batch,self.h.t.now)
            self.assertEqual("NATIVE_MINUTE_VALIDATED",status)
            status=source._apply(st,self.symbol,batch,bars)
            return status,source._valid_entry(self.symbol,claim.identity,encode(claim.item)[1])
        after_revised=reconstruction(self.original[:-1]+(changed,))
        self.assertEqual(("MINUTE_REBUILD_REQUIRED",False),after_revised)
        old_only=reconstruction(self.original)
        self.assertEqual(("MINUTE_WINDOW_UPDATED",True),old_only)
        self.assertEqual(prior,self.durable())
        self.assertEqual(0,self.h.t.count(self.h.buy.reserved));self.assertEqual(0,self.h.t.count(applications))
        self.assertEqual(0,self.h.t.count(evidence));self.assertEqual([],self.h.buy_fake.requests)
        print("KR_851_ACTUAL_HTTP_OVERLAP "+json.dumps(dict(mode=mode,holdings=self.load,actual_initial=38,
            exact_old_record_replay="MINUTE_NO_NEW_COMPLETION",actual_new_http="MINUTE_REBUILD_REQUIRED",
            local_blocked=True,actual_callback_count=1,old_claim_preserved=True,new_source_no_read=True,
            revised_startup_rebuild=after_revised[0],old_exact_startup_reconstruct=old_only[0],
            no_durable_conflict_marker_claim=True,source_auth=False,orders=0),sort_keys=True))
