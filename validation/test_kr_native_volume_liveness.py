"""Validation-only liveness diagnostic; no source ticket, schema or BUY mutation."""
from datetime import timedelta
from decimal import Decimal
import json,os,time,unittest
import sqlalchemy as sa

from test_kr_native_cumulative_owner_continuity import KRVolumeContinuity
from tests.compact_core_v4.test_native_ws_ingress import ack,kr_trade
from tests.compact_core_v4.test_kr_ws_volume import DailyFixture
from trader.compact_core_v4.ws_owner import ScopedWSOwner
from trader.compact_core_v4.kr_ws_volume import native_volume_proof
from trader.compact_core_v4.kr_entry_advisory import evaluate_kr_entry_advisory
from trader.settlement.schema import applications,evidence

MODES=("coherent-4hz","coherent-20hz","regression-recovery","missing-recovery","price-recovery",
       "vwap-recovery","reack-recovery","generation-recovery","expiry-only")

class LivenessDiagnostic(KRVolumeContinuity):
    def actual_q(self,volume,*,price=25,vwap=19):
        f=kr_trade(self.target).split("^");f[1]=self.now.strftime("%H%M%S");f[2]=str(price)
        f[6]=str(vwap);f[10]=str(price);f[11]=str(price-1);f[13]=str(volume)
        f[33]=self.scope.trading_date.strftime("%Y%m%d")
        r=self.ingress.ingest(self.owner,"0|H0STCNT0|1|"+"^".join(f),received_at=self.now)
        self.assertEqual("TRADE",r.status);return r.quotes[0]

    def current_local(self):
        return self.gate._read_kr_volume_observation(self.owner,self.target,now=self.now,
            max_source_age=timedelta(seconds=3),max_observed_age=timedelta(seconds=3),
            require_two_sided=True,require_exchange_clock=True)

    def test_liveness(self):
        n=int(os.environ["KR_VOLUME_LOAD"]);mode=os.environ["KR_VOLUME_LIVENESS_MODE"]
        self.assertIn(mode,MODES);self.extend(n)
        claim=self.opening();self.gate=ScopedWSOwner();self.owner_start(1)
        daily=DailyFixture([dict(date=self.scope.trading_date-timedelta(days=i),volume=10000+i) for i in range(1,51)])
        self.actual_q(12000)
        # All source clocks are synthetic continuously advanced from actual
        # elapsed monotonic time; never claim historical exchange/host auth.
        base=self.now;start=time.monotonic()
        def stamp():
            self.now=base+timedelta(seconds=time.monotonic()-start)
        def policy(q):
            actual,p=native_volume_proof(self.gate,self.scope,self.target,now=self.now,
                max_age=timedelta(seconds=3),bars=daily,entry_style="ENTRY_PULLBACK",
                daily_source="fixture-native-prior",trigger_ok=True)
            if actual is None:return p,None
            self.assertIs(actual,q)
            if p["confirmation_state"]!="VERIFIED" or q.native_weighted_average is None:return p,None
            d=evaluate_kr_entry_advisory(claim.item,quote=q,now=self.now,style="ENTRY_PULLBACK",
                vwap=float(q.native_weighted_average),vwap_verified=True,pivot=40.0,trigger_ok=True,setup_ok=True,
                order_price=float(q.ask),native_price_field="ask")
            return p,d
        stamp();original_owner=self.owner;first=self.actual_q(13000)
        first_w=self.current_local();self.assertIs(first,first_w.quote);self.assertEqual("NOT_LOWER_THAN_RETAINED_HIGH",first_w.state)
        p,d0=policy(first);self.assertEqual("VERIFIED",p["confirmation_state"])
        self.assertEqual("READY_SHADOW",d0["state"]);self.assertTrue(d0["not_order_authorization"])
        deadline=min(first.event.source_at,first.event.observed_at)+timedelta(seconds=3)
        period=.05 if mode=="coherent-20hz" else .25
        previous=first.native_cumulative_volume
        sticky=True;records=[];peer_quotes=0;last=first
        econ=lambda q:(q.last,q.bid,q.ask,q.native_weighted_average)
        def measure(q,i):
            nonlocal sticky,previous
            w=self.current_local()
            p,d=policy(q) if w is not None else ({"confirmation_state":"UNKNOWN"},None)
            same_owner=self.owner==original_owner
            # This is a test-only hypothetical conservative continuity
            # projection on every accepted source observation, NOT ticket or
            # runtime authority. Same event identity/body retained separately.
            safe_step=(w is not None and w.quote is q and same_owner
                and self.gate.is_event_current(original_owner,first.event)
                and q.event.scope==first.event.scope and q.event.generation==first.event.generation
                and q.native_cumulative_volume is not None and previous is not None
                and q.native_cumulative_volume>=previous
                and w.state!="KNOWN_REGRESSION" and econ(q)==econ(first)
                and p["confirmation_state"]=="VERIFIED" and d==d0)
            if not safe_step:sticky=False
            if q.native_cumulative_volume is not None:previous=q.native_cumulative_volume
            within=self.now<=deadline
            exact=bool(w is not None and w.quote is first and same_owner and within)
            records.append(dict(i=i,elapsed_ms=(self.now-base).total_seconds()*1000,
                within=within,exact_latest=exact,same_policy=d==d0,volume_proven=p["confirmation_state"],
                local_state=None if w is None else w.state,old_generation_current=self.gate.is_event_current(original_owner,first.event),
                coherent_step=bool(safe_step),hypothetical_continuous=bool(sticky and within),same_economics=econ(q)==econ(first),
                original_source_retained=True))
        measure(first,0)
        if mode=="expiry-only":
            # No quote refresh or new event; let exact original deadline expire
            # during actual continuous wall wait.
            for i,delay in enumerate((1,2,3.25),1):
                remaining=start+delay-time.monotonic()
                if remaining>0:time.sleep(remaining)
                stamp();measure(first,i)
        else:
            count=int(3.25/period)+1
            for i in range(1,count):
                remain=start+i*period-time.monotonic()
                if remain>0:time.sleep(remain)
                stamp()
                volume=13000+i if mode!="coherent-20hz" else 13000
                price=25;vwap=19
                if i==2:
                    if mode=="regression-recovery":volume=12345
                    if mode=="missing-recovery":volume=0
                    if mode=="price-recovery":price=26
                    if mode=="vwap-recovery":vwap=20
                    if mode=="reack-recovery":
                        self.assertEqual("SUBSCRIPTION_REJECTED",self.ingress.ingest(self.owner,ack("H0STCNT0",self.target,"1"),received_at=self.now).status)
                        self.assertTrue(self.ingress.record_sent(self.owner,"H0STCNT0",self.target))
                        self.assertEqual("ACK",self.ingress.ingest(self.owner,ack("H0STCNT0",self.target),received_at=self.now).status)
                        self.assertIsNone(self.current_local())
                    if mode=="generation-recovery":
                        self.assertTrue(self.gate.retire(self.owner,verified_disconnect=True));self.owner_start(2)
                        self.assertIsNone(self.current_local())
                last=self.actual_q(volume,price=price,vwap=vwap)
                # Interleave genuine scoped native packets for the 5/10/15
                # held and seven other candidate sources, without evaluating
                # their BUY or protection authority.
                for sym in self.held+self.candidates[1:]:
                    q=self.read_trade(sym,20000+i,mark=100 if sym in self.held else 25)
                    self.assertEqual(sym,q.event.symbol);peer_quotes+=1
                measure(last,i)
        within=[x for x in records if x["within"]]
        self.assertGreaterEqual(len(within),2)
        self.assertFalse(records[-1]["within"])
        self.assertFalse(records[-1]["hypothetical_continuous"])
        if mode.startswith("coherent-"):
            self.assertTrue(all(x["same_policy"] and x["coherent_step"] for x in within))
            self.assertEqual(1,sum(x["exact_latest"] for x in within))
            self.assertEqual(len(within),sum(x["hypothetical_continuous"] for x in within))
        elif mode=="expiry-only":
            self.assertTrue(all(x["exact_latest"] for x in within))
            self.assertFalse(records[-1]["exact_latest"])
        else:
            fault=records[2]
            self.assertTrue(fault["within"]);self.assertFalse(fault["coherent_step"])
            self.assertTrue(any(x["same_policy"] and x["within"] for x in records[3:]))
            self.assertFalse(any(x["hypothetical_continuous"] for x in records[2:]))
        # No reservation, actual order or economic effects.
        self.assertEqual([0,0,0,0],[len(x) for x in self.target_rows()])
        self.assertEqual(0,self.count(applications));self.assertEqual(0,self.count(evidence))
        e=self.rt._inbox.events
        with self.engine.connect() as db:
            self.assertEqual("CLAIMED",db.execute(sa.select(e.c.state).where(e.c.identity==claim.identity)).scalar_one())
            self.assertEqual(7,db.execute(sa.select(sa.func.count()).select_from(e).where(e.c.state=="PENDING")).scalar_one())
        print("KR_VOLUME_LIVENESS_DIAGNOSTIC "+json.dumps(dict(load=n,candidates=8,mode=mode,
            scheduled_hz=0 if mode=="expiry-only" else 1/period,actual_wall_ms=(time.monotonic()-start)*1000,
            frames=len(records),peer_quotes=peer_quotes,within=len(within),exact_latest=sum(x["exact_latest"] for x in within),
            same_policy=sum(x["same_policy"] for x in within),hypothetical_continuous=sum(x["hypothetical_continuous"] for x in within),
            expired_last=not records[-1]["within"],source_clock_synthetic=True,fixture_order_authority=False,
            target_reservations=0,target_post=0,records=records),sort_keys=True))
