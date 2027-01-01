"""V4 exact approved baseline: original source recovery vs retained incremental window.
Only read-only advisory geometry and isolated durable event identity checks.
A manual full BarWindow below is a counterfactual geometry witness, NOT a
product rebuild API, order authority, original KIS authentication or replay.
"""
from datetime import datetime,timedelta,date
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo
from hashlib import sha256
from time import perf_counter
import json,os,unittest
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Scope,Lane,DecisionEvent,ClockSource
from trader.compact_core_v4.completed_bars import IncrementalBarWindow,BarWindow
from trader.compact_core_v4.decision_inputs import BoundDecisionInput
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.native_quote_adapter import adapt_native_quote
from trader.compact_core_v4.us_native_trade_clock import native_us_trade_clock
from trader.compact_core_v4.us_entry_advisory import evaluate_us_entry_advisory
from trader.compact_core_v4.kr_entry_advisory import evaluate_kr_entry_advisory
from trader.compact_core_v4.prep_workset import PrepLockEvidence,build_workset
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4.decision_payload import event_identity
from test_kr_session_gate import window
from test_us_session_runtime import plan
import test_buy_cash_gate as fixture

N=int(os.environ["CC_V4_MINUTE_LOAD"]);path=Path(os.environ["CC_V4_MINUTE_WITNESS"])
def canonical(v):return json.dumps(v,sort_keys=True,separators=(",",":"),allow_nan=False,ensure_ascii=False)
THRESHOLDS=dict(min_opening_bars=30,min_rr=1.5,max_stop_distance=.025,max_spread=.003,max_chase=.008)
PREP=dict(breakout_pivot_price=100.2,timing_target_reference=110)
class NativeRebuildBaseline(unittest.TestCase):
    setUp=fixture.BuyCashGateTest.setUp
    count=fixture.BuyCashGateTest.count
    def tearDown(self):
        if hasattr(self,"rt"):self.rt.metadata.drop_all(self.engine)
        fixture.BuyCashGateTest.tearDown(self)
    def reopen(self):
        if self.scope.market=="KR":
            return IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,protection_window=window(self.scope,"protection_day"),
                entry_window=window(self.scope),workset=self.work,clock=lambda:self.now,writer_term=1)
        return IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=plan(self.scope),
                workset=self.work,clock=lambda:self.now,writer_term=1)
    def quote(self,symbol,now,px):
        market=self.scope.market;source=now-timedelta(seconds=1)
        row=dict(market=market,symbol=symbol,requested_symbol=symbol,source_identity="KIS_WS_PARSED_SYMBOL",
            received_at=now.timestamp(),last=str(px),bid=str(px-Decimal(".01")),ask=str(px if market=="KR" else px+Decimal(".01")))
        if market=="KR":
            row.update(source="KIS_WEBSOCKET",shared_generation="quote-fixture",stck_bsop_date=source.strftime("%Y%m%d"),
                stck_cntg_hour=source.strftime("%H%M%S"))
            q=adapt_native_quote(row,scope=self.scope,symbol=symbol,expected_generation="quote-fixture",local_sequence=1)
        else:
            kst=source.astimezone(ZoneInfo("Asia/Seoul"))
            proof=native_us_trade_clock(exchange="NASDAQ",local_day=source.strftime("%Y%m%d"),local_time=source.strftime("%H%M%S"),
                kst_day=kst.strftime("%Y%m%d"),kst_time=kst.strftime("%H%M%S"))
            self.assertIsNotNone(proof)
            row.update(source="KIS_WEBSOCKET_COLLECTOR",collector_generation="quote-fixture",exchange="NASDAQ",us_native_clock=proof)
            q=adapt_native_quote(row,scope=self.scope,symbol=symbol,expected_generation="quote-fixture",local_sequence=1,expected_exchange="NASDAQ")
        self.assertIsNotNone(q);self.assertEqual(ClockSource.NATIVE_EXCHANGE,q.event.clock_source)
        return q
    def evaluate(self,bar,win,now):
        item=BoundDecisionInput(Lane.ENTRY,bar.event,bar=bar,window=win)
        px=bar.close;q=self.quote(bar.event.symbol,now,px)
        if self.scope.market=="US":
            return item,evaluate_us_entry_advisory(item,quote=q,now=now,style="ENTRY_PULLBACK",prep=PREP,thresholds=THRESHOLDS,
                verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
        return item,evaluate_kr_entry_advisory(item,quote=q,now=now,style="ENTRY_PULLBACK",vwap=99.,vwap_verified=True,
            pivot=110.,trigger_ok=True,setup_ok=True,order_price=float(px),native_price_field="ask")
    def check_item(self,x):
        market=self.scope.market;opening=datetime.fromisoformat(x["opening"]);symbol=x["symbol"]
        source="KIS_FHKST03010200" if market=="KR" else "KIS_OVERSEAS_1M"
        close=opening.replace(hour=13 if market=="US" else 15,minute=0 if market=="US" else 30)
        # Dec24 US original synthetic source is within actual early session
        # cutoff; explicit fixture close13:00 rather than assume regular close.
        key="timestamp" if market=="KR" else "time_et"
        def index(row):return int((datetime.fromisoformat(row[key])-opening).total_seconds()/60)
        def bar_for(row,stage):
            i=index(row);meta=stage["fixture_observations"][str(i)]
            b=adapt_verified_bar(row,scope=self.scope,symbol=symbol,source=source,generation="fixture-observation-sequence",
                local_sequence=meta["seq"],observed_at=datetime.fromisoformat(meta["observed_at"]),session_open=opening,
                session_close=close,verified_native_scope=True)
            self.assertIsNotNone(b);self.assertEqual(b.start,opening+timedelta(minutes=i))
            return b
        stages=x["stages"];initial=stages[0]
        win=IncrementalBarWindow(self.scope,symbol,source,"fixture-observation-sequence",session_open=opening,recent_limit=30)
        for row in initial["rows"]:self.assertEqual("ADDED",win.add(bar_for(row,initial)))
        initial_state=win.snapshot();rebuild_hits=[]
        for stage in stages[1:]:
            rows={index(row):row for row in stage["rows"]}
            for i in stage["incoming_indices"]:
                if i not in rows or (stage["conflicts"] and i==3):continue
                b=bar_for(rows[i],stage);before=win.snapshot();status=win.add(b)
                if status=="REBUILD_REQUIRED":
                    self.assertEqual(before,win.snapshot());rebuild_hits.append(i)
                else:self.assertIn(status,("DUPLICATE","ADDED"))
        final=stages[-1];self.assertEqual(0,final["conflicts"]);now=datetime.fromisoformat(final["now"]);self.now=now
        self.assertEqual(x["final_sha256"],sha256(canonical(final["rows"]).encode()).hexdigest())
        self.assertEqual(list(range(len(final["rows"]))),[index(row) for row in final["rows"]])
        bars=tuple(bar_for(row,final) for row in final["rows"])
        if market=="US":
            records={v[0]:v for v in final["proof"]["records"]}
            self.assertEqual(len(bars),len(records))
            for row,b in zip(final["rows"],bars):
                record=records[row[key]]
                self.assertEqual(row,json.loads(record[1]))
                self.assertEqual(b.event.observed_at,datetime.fromisoformat(record[2]))
        else:
            proof=final["proof"]["artifact"];body={k:v for k,v in proof.items() if k!="sha256"}
            self.assertEqual(proof["sha256"],sha256(canonical(body).encode()).hexdigest())
            self.assertEqual("KIS_FHKST03010200",proof["source"])
            self.assertEqual(proof["trade_date"],self.scope.trading_date.isoformat())
            self.assertEqual(proof["code"],symbol);self.assertEqual([],proof["source_conflicts"])
            self.assertEqual(now,datetime.fromisoformat(proof["as_of"]))
        # A naive restart via existing add() on sorted source rows preserves
        # original fixture observation order/clocks, not manufacture fresh times.
        restart=IncrementalBarWindow(self.scope,symbol,source,"fixture-observation-sequence",session_open=opening,recent_limit=30)
        restart_reject=[]
        for b in bars:
            st=restart.add(b)
            if st!="ADDED":restart_reject.append((index(final["rows"][bars.index(b)]),st))
        old=win.snapshot()
        if x["kind"]=="gap":
            self.assertEqual([3,42],rebuild_hits)
            self.assertTrue(old.coverage_has_gap);self.assertEqual(len(bars)-2,old.count)
            self.assertTrue(restart_reject)
        elif x["kind"]=="correction":
            self.assertEqual([3],rebuild_hits);self.assertEqual(len(bars),old.count)
            self.assertNotEqual(old.opening_bars[3].close,bars[3].close)
            self.assertTrue(restart_reject)
        else:
            self.assertEqual([],rebuild_hits);self.assertEqual([],restart_reject)
        # Geometry only: manually construct exact immutable bounded window
        # from original source rows, preserving older/later observation times
        # and sequences. NO product reconstruction or entry wake authority.
        volume=sum(b.volume for b in bars)
        turnover=None if any(b.turnover is None for b in bars) else sum((b.turnover for b in bars),Decimal(0))
        full=BarWindow(bars[:30],bars[-30:],len(bars),volume,turnover,True,False)
        old_item,old_d=self.evaluate(old.recent_bars[-1],old,now)
        full_item,full_d=self.evaluate(bars[-1],full,now)
        self.assertEqual(old_item.event,full_item.event)
        if final["decision"]!=full_d:print("V4_NATIVE_MINUTE_GEOMETRY_MISMATCH",dict(market=market,kind=x["kind"],original=final["decision"],v4=full_d),flush=True)
        if market=="US":self.assertEqual(final["decision"],full_d)
        else:
            # V1 pure shared advisory; separately record actual original
            # V1/V2 source-policy verdicts, no assertion of operating profile.
            self.assertEqual(final["decision"],full_d)
        if x["kind"]=="healthy":self.assertEqual(full,old)
        else:
            self.assertNotEqual(full,old)
            self.assertEqual(event_identity(old_item),event_identity(full_item))
            # Actual PG advisory identity conflict: an old queued immutable
            # native decision cannot silently adopt a different history.
            # Observation-only workset itself must not create an ENTRY event.
            self.assertEqual((),self.rt.offer_bars(((bars[-1],full),)))
            inbox=self.rt._inbox
            self.assertEqual(("QUEUED",),inbox.offer_completed_entries((old_item,)))
            with self.engine.connect() as db:
                saved=dict(db.execute(sa.select(inbox.events).where(inbox.events.c.identity==event_identity(old_item))).mappings().one())
            self.assertEqual(("IDENTITY_CONFLICT",),inbox.offer_completed_entries((full_item,)))
            self.assertEqual(("DUPLICATE",),inbox.offer_completed_entries((old_item,)))
            self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g);self.rt=self.reopen()
            with self.engine.connect() as db:
                self.assertEqual(saved,dict(db.execute(sa.select(self.rt._inbox.events).where(
                    self.rt._inbox.events.c.identity==event_identity(old_item))).mappings().one()))
            self.assertEqual(("IDENTITY_CONFLICT",),self.rt._inbox.offer_completed_entries((full_item,)))
        # Data-only stage: no attempt/action/cash/order/securities purchase.
        self.assertEqual(0,self.count(self.g.actions));self.assertEqual(0,self.count(self.g.attempts))
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.reservations))
        self.assertEqual(0,self.count(self.g.dispatch_journal));self.assertEqual(0,self.count(self.g.receipts))
        self.assertEqual((),self.rt.offer_bars(((bars[-1],full),)))
        print("V4_NATIVE_MINUTE_REBUILD_BASELINE",dict(market=market,day=x["day"],symbol=symbol,kind=x["kind"],
            source_rows=len(bars),original_state=final["decision"]["state"],original_reason=final["decision"]["reason"],
            old_state=old_d["state"],old_reason=old_d["reason"],full_state=full_d["state"],full_reason=full_d["reason"],
            old_count=old.count,old_gap=old.coverage_has_gap,old_opening_count=len(old.opening_bars),
            full_count=full.count,full_volume=full.volume,rebuild_hits=rebuild_hits,restart_naive_rejected=len(restart_reject),
            original_geometry_equal=full_d==final["decision"],same_event_conflict=x["kind"]!="healthy",
            policy_v1=None if market=="US" else (final["proof"]["original_v1_verdict"]["state"],final["proof"]["original_v1_verdict"]["reason"]),
            policy_v2=None if market=="US" else (final["proof"]["original_v2_verdict"]["state"],final["proof"]["original_v2_verdict"]["reason"]),
            native_store_original_sequence_available=False,native_store_per_row_observed_available=market=="US",
            exposure_or_order_authority=False),flush=True)
    def run_group(self,market,day):
        data=json.loads(path.read_text())
        self.assertTrue(data["synthetic"]);self.assertEqual(data["n"],N)
        self.assertEqual(data["source_sha"],"206e2604104f1d5dd9d1e824fb200cf9ad9238f2")
        self.assertEqual(data["account_scope"],self.scope.account+":"+self.scope.epoch)
        items=[x for x in data["items"] if x["market"]==market and date.fromisoformat(x["day"])==day]
        self.assertEqual(1 if day==date(2027,1,4) else N,len(items))
        self.scope=Scope(market,self.scope.account,day,self.scope.epoch)
        symbols=[x["symbol"] for x in items];cap=4 if market=="US" else 5
        hot=tuple(symbols[:cap]);warm=tuple(symbols[cap:2*cap])
        prep=PrepLockEvidence(self.scope,hot,warm,frozenset(),sha256(canonical([hot,warm]).encode()).hexdigest(),True)
        w=build_workset(scope=self.scope,pb1_holdings=frozenset(),infinite_holdings=frozenset(),verified_position_ownership=True,prep=prep)
        self.assertEqual("PREP_OBSERVATION_ONLY",w.prep_state);self.assertEqual(frozenset(hot+warm),w.workset.observation_candidates)
        self.assertEqual(frozenset(),w.workset.entry_candidates)
        self.work=w.workset;self.now=datetime.fromisoformat(items[0]["stages"][-1]["now"]);self.rt=self.reopen()
        self.rt.metadata.drop_all(self.engine);self.rt.metadata.create_all(self.engine)
        self.rt._inbox.initialize(self.scope,Lane.ENTRY,capacity=4,term=1)
        start=perf_counter()
        for x in items:self.check_item(x)
        print("V4_NATIVE_MINUTE_SOURCE_LOAD",dict(market=market,day=day.isoformat(),observed_source_symbols=len(items),locked_observation=len(hot+warm),
            eligible=0,elapsed_ms=(perf_counter()-start)*1000,advisory_order_authority=False),flush=True)
    def test_kr_normal(self):self.run_group("KR",date(2026,12,24))
    def test_us_normal(self):self.run_group("US",date(2026,12,24))
    def test_kr_delayed(self):self.run_group("KR",date(2027,1,4))
