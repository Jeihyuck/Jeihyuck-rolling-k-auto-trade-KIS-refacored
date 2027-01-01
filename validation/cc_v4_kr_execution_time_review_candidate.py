"""Actual existing ordinary/dedicated native lifecycle, optional clock review."""
from dataclasses import replace
from time import perf_counter_ns
import math,statistics
from unittest.mock import patch
import cc_v4_kr_execution_time_review_baseline as baseline
from cc_v4_kr_execution_time_review_baseline import *
from trader.compact_core_v4.kr_order_clock_review import inspect_kr_clock_quality
from trader.compact_core_v4.settlement_inbox import _digest
from trader.compact_core_v4.kr_order_clock_review import _identity
from trader.settlement.core import ExactKRCumulativeBuyObservation, ExactKRCumulativeSellObservation, _evidence_id
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox

class CandidateAudit:
    def read(self,seen,expected_owner):
        old=super().read(seen,expected_owner)
        attempts=tuple(dict.fromkeys(x["attempt"] for x in seen.values()))
        def read(ids=attempts,scope=None):
            return (self.rt.review_kr_clock_quality(attempt_ids=ids) if scope is None else
                inspect_kr_clock_quality(self.g,self.buy,scope=scope,attempt_ids=ids,receipt_runtime=self.rt.receipts))
        with self.engine.connect() as db:before=self.snap(db)
        good=read()
        self.assertEqual(attempts,tuple(x.attempt_id for x in good))
        for res in good:
            rr=[x for x in old if x["attempt"]==res.attempt_id]
            self.assertEqual(rr[0]["side"],res.side)
            available=rr[0]["stored_raw"]
            self.assertEqual(available,res.order_clock_available)
            self.assertEqual(rr[0]["stored_native_order_clock"],None if res.native_order_clock is None else res.native_order_clock.isoformat())
            self.assertEqual("EXECUTION_TIMESTAMP_UNPROVEN",res.execution_time_quality)
            self.assertIsNone(res.native_execution_timestamp)
        self.assertEqual(good,read())
        self.assertEqual((),read(()))
        for scope in (replace(self.rt._scope,account="practice:foreign"),
            replace(self.rt._scope,epoch="foreign"),replace(self.rt._scope,trading_date=self.rt._scope.trading_date+timedelta(days=1))):
            self.assertTrue(all(not x.order_clock_available and x.side is None for x in read(scope=scope)))
        self.assertFalse(read(("missing-attempt",))[0].order_clock_available)
        with self.assertRaises(ValueError):read((attempts[0],attempts[0]))
        with self.engine.connect() as db:self.assertEqual(before,self.snap(db))
        # Actual isolated durable fault and exact restore, not a repair path.
        target=next(x for x in good if x.order_clock_available)
        rr=next((d for d,x in seen.items() if x["attempt"]==target.attempt_id))
        rec=self.g.receipts
        with self.engine.connect() as c:
            row=dict(c.execute(sa.select(rec).where(rec.c.digest==rr)).mappings().one())
            journal=dict(c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id==target.attempt_id)).mappings().one())
            ev=dict(c.execute(sa.select(evidence).where(evidence.c.client_order_key==row["body"]["observation"]["client_order_key"]).limit(1)).mappings().one())
        def fault(table,key,original,changes):
            with self.engine.begin() as c:
                c.execute(table.update().where(key).values(**changes))
            try:
                with self.engine.connect() as c:broken=self.snap(c)
                observed=read((target.attempt_id,))[0]
                self.assertFalse(observed.order_clock_available);self.assertIsNone(observed.native_order_clock)
                self.assertIsNone(observed.native_execution_timestamp)
                with self.engine.connect() as c:self.assertEqual(broken,self.snap(c))
            finally:
                with self.engine.begin() as c:c.execute(table.update().where(key).values(**{k:original[k] for k in changes}))
            self.assertEqual(good,read())
        for name,val in (("ord_tmd","999999"),("ord_tmd",93800),("ord_dt","20260101"),("sll_buy_dvsn_cd","ZZ"),("odno","9999999999")):
            proof=copy.deepcopy(row["native_kr_book_proof"]);proof["data"]["row"][name]=val;proof["digest"]=raw_rows_digest(proof["data"])
            fault(rec,rec.c.digest==rr,row,{"native_kr_book_proof":proof})
        fault(rec,rec.c.digest==rr,row,{"native_kr_book_proof":None})
        bad=copy.deepcopy(row["body"]);bad["observation"]["position_cycle_id"]="foreign"
        fault(rec,rec.c.digest==rr,row,{"body":bad})
        fault(self.g.dispatch_journal,self.g.dispatch_journal.c.attempt_id==target.attempt_id,journal,{"token_digest":"invalid"})
        fault(evidence,evidence.c.evidence_id==ev["evidence_id"],ev,{"execution_qty":1})
        self.assertEqual(good,read())
        # Original advisory and exact event must still be present. Do not
        # trust a self-consistent journal derived from its own contents.
        own=self.rt._buy.outcomes if target.side=="BUY" else self.rt._sell.outcomes
        events=self.rt._inbox.events
        with self.engine.connect() as c:
            outcome=dict(c.execute(sa.select(own).filter_by(attempt_id=target.attempt_id)).mappings().one())
            event=dict(c.execute(sa.select(events).filter_by(identity=outcome["identity"])).mappings().one())
            attempt=dict(c.execute(sa.select(self.g.attempts).filter_by(attempt_id=target.attempt_id)).mappings().one())
            app=dict(c.execute(sa.select(applications).filter_by(client_order_key=row["body"]["observation"]["client_order_key"])).mappings().one())
        fault(own,own.c.attempt_id==target.attempt_id,outcome,{"digest":"0"*64})
        alternate=Lane.PB1_PROTECTION
        fault(events,events.c.identity==event["identity"],event,{"lane_key":IsolatedDurableDecisionInbox.key(self.rt._scope,alternate)})
        fault(events,events.c.identity==event["identity"],event,{"payload":"{}"})
        fault(self.g.attempts,self.g.attempts.c.attempt_id==target.attempt_id,attempt,{"attempt_state":"CREATED"})
        fault(applications,applications.c.settlement_key==app["settlement_key"],app,{"settlement_status":"QUANTITY_PENDING"})
        with self.engine.begin() as c:c.execute(own.delete().where(own.c.attempt_id==target.attempt_id))
        try:
            self.assertFalse(read((target.attempt_id,))[0].order_clock_available)
        finally:
            with self.engine.begin() as c:c.execute(own.insert().values(**outcome))
        self.assertEqual(good,read())
        # Coherently linked contradictory economic receipt/evidence. Re-read
        # the exact lower cumulative watermark; the latest valid app remains.
        with self.engine.connect() as c:
            partial=min((dict(x) for x in c.execute(sa.select(rec).filter_by(attempt_id=target.attempt_id)).mappings()),
                key=lambda x:x["body"]["observation"]["cumulative_qty"])
            pe=dict(c.execute(sa.select(evidence).filter_by(evidence_digest=partial["body"]["observation"]["evidence_digest"])).mappings().one())
        def coherent_amount(amount,replace_prior):
            b=copy.deepcopy(partial["body"]);p=copy.deepcopy(partial["native_kr_book_proof"]);raw=p["data"]["row"]
            o=b["observation"];q=o["cumulative_qty"];avg=Decimal(amount)/q
            raw["tot_ccld_amt"]=str(amount);raw["avg_prvs"]=str(int(avg))
            digest=raw_rows_digest((raw,));o["cumulative_notional"]=str(amount);o["execution_price"]=str(avg);o["evidence_digest"]=digest
            p["data"]["stable"]["row_digest"]=digest
            p["data"]["stable"]["notional" if target.side=="BUY" else "cumulative_notional"]=str(amount)
            p["data"]["book_rows_sha256"]=digest;p["digest"]=raw_rows_digest(p["data"])
            typed=dict(o);typed["broker_trade_date"]=datetime.fromisoformat(o["broker_trade_date"]).date()
            typed["cumulative_notional"]=Decimal(amount);typed["execution_price"]=avg
            obs=(ExactKRCumulativeBuyObservation if target.side=="BUY" else ExactKRCumulativeSellObservation)(**typed)
            newr=partial|dict(digest=_digest(b),body=b,native_kr_book_proof=p)
            newe=pe|dict(evidence_id=_evidence_id(obs),evidence_digest=digest,execution_price=avg)
            with self.engine.begin() as c:
                if replace_prior:
                    c.execute(rec.delete().where(rec.c.digest==partial["digest"]))
                    c.execute(evidence.delete().where(evidence.c.evidence_id==pe["evidence_id"]))
                c.execute(rec.insert().values(**newr));c.execute(evidence.insert().values(**newe))
            try:
                with self.engine.connect() as c:broken=self.snap(c)
                self.assertFalse(read((target.attempt_id,))[0].order_clock_available)
                with self.engine.connect() as c:self.assertEqual(broken,self.snap(c))
            finally:
                with self.engine.begin() as c:
                    c.execute(rec.delete().where(rec.c.digest==newr["digest"]))
                    c.execute(evidence.delete().where(evidence.c.evidence_id==newe["evidence_id"]))
                    if replace_prior:
                        c.execute(rec.insert().values(**partial));c.execute(evidence.insert().values(**pe))
            self.assertEqual(good,read())
        coherent_amount(int(partial["body"]["observation"]["cumulative_notional"])+1,False)
        coherent_amount(int(app["applied_notional"])+1,True)
        # Single exact account inventory cap: genuinely retained unrelated
        # fault rows fill the budget, not fabricated clock proof. Exactly128
        # rows may be reviewed; 129 denies the whole manifest. Foreign body
        # only is deliberately outside this diagnostic, direct attempt is not.
        with self.assertRaises(ValueError):read(tuple(str(i) for i in range(16)))
        with self.engine.connect() as c:
            initial=c.execute(sa.select(sa.func.count()).select_from(rec).where(rec.c.market=="KR",rec.c.account==self.account)).scalar_one()
        def unrelated(i,account=None,direct=False):
            b=copy.deepcopy(partial["body"]);b["identity"]["lifecycle_id"]="unrelated-"+str(i)
            b["identity"]["account_id"]=account or self.account
            b["attempt_id"]="other-"+str(i);b["observation"]["client_order_key"]="other-"+str(i)
            b["observation"]["position_cycle_id"]=b["identity"]["lifecycle_id"]
            b["observation"]["account_scope"]=b["identity"]["account_id"]
            return partial|dict(digest=_digest(b),body=b,attempt_id=target.attempt_id if direct else b["attempt_id"],
                account=account or self.account)
        fillers=[unrelated(i) for i in range(128-initial)]
        extra=unrelated(1000);foreign=unrelated(1001,"foreign-account")
        anchor=unrelated(1002,"foreign-account",True)
        with self.engine.begin() as c:c.execute(rec.insert(),fillers+[foreign])
        try:
            self.assertEqual(good,read())
            # Exact attempt ID in foreign physical scope still contradicts
            # every supplied result even though no foreign body scan occurs.
            with self.engine.begin() as c:
                c.execute(rec.delete().where(rec.c.digest==fillers[-1]["digest"]))
                c.execute(rec.insert().values(**anchor))
            try:
                self.assertTrue(all(not x.order_clock_available and x.reason=="RETAINED_ORIGINAL_UNPROVEN" for x in read()))
            finally:
                with self.engine.begin() as c:
                    c.execute(rec.delete().where(rec.c.digest==anchor["digest"]))
                    c.execute(rec.insert().values(**fillers[-1]))
            with self.engine.begin() as c:c.execute(rec.insert().values(**extra))
            try:
                over=read()
                self.assertEqual(attempts,tuple(x.attempt_id for x in over))
                self.assertTrue(all(not x.order_clock_available and x.reason=="RECEIPT_SCOPE_CAP" for x in over))
            finally:
                with self.engine.begin() as c:c.execute(rec.delete().where(rec.c.digest==extra["digest"]))
        finally:
            with self.engine.begin() as c:c.execute(rec.delete().where(rec.c.digest.in_([x["digest"] for x in fillers+[foreign]])))
        self.assertEqual(good,read())
        # Default is the exact existing method (unchanged source); compare
        # incremental optional report, not a same-function speed claim.
        samples={k:[] for k in ("default","default_plus_optional")};counts={k:[] for k in samples}
        for i in range(21):
            for mode in (tuple(samples) if i%2==0 else tuple(reversed(samples))):
                statements=[]
                def trace(conn,cursor,statement,params,context,many):statements.append(statement)
                sa.event.listen(self.engine,"before_cursor_execute",trace)
                try:
                    start=perf_counter_ns()
                    activity=self.rt.review_attempt_activity(attempt_ids=attempts)
                    if mode!="default":self.assertEqual(good,read())
                    ms=(perf_counter_ns()-start)/1e6
                finally:sa.event.remove(self.engine,"before_cursor_execute",trace)
                self.assertEqual("CONFIRMED_ORDER_ACTIVITY",activity.state)
                self.assertFalse(any(s.strip().upper().startswith(("UPDATE","INSERT","DELETE")) or "FOR UPDATE" in s.upper() for s in statements))
                if i:samples[mode].append(ms);counts[mode].append(len(statements))
        def stats(xs):return dict(mean=statistics.mean(xs),p95=sorted(xs)[math.ceil(.95*len(xs))-1],max=max(xs),raw=xs)
        with self.engine.connect() as db:self.assertEqual(before,self.snap(db))
        marker("KR_CLOCK_OPTIONAL",dict(backend=self.engine.dialect.name,owner=expected_owner,
            clocks=[asdict(x) for x in good],faults=17,foreign=3,total_cap=128,manifest_cap=15,foreign_direct_denied=True,unchanged=True,default_outputs_unchanged=True,
            perf={k:stats(v)|dict(sql=counts[k]) for k,v in samples.items()},network=0,actual_orders=0))
        return old
class Ordinary(CandidateAudit,baseline.Ordinary):pass
class Dedicated(CandidateAudit,baseline.Dedicated):pass
class Candidate(unittest.TestCase):
    def test_ordinary(self):
        t=Ordinary();t.setUp()
        try:t.exercise()
        finally:t.tearDown();t.doCleanups()
    def test_dedicated(self):
        t=Dedicated();t.setUp()
        try:t.exercise()
        finally:t.tearDown();t.doCleanups()
if __name__=="__main__":unittest.main()
