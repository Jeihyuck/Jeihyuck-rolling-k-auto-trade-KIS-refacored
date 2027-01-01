"""Approved d232 native soft confirmation lacks durable independent round state.
Actual WS owner+reopen and existing native policy, no injected state as order
authority, distinct read-only original geometry and healthy actual sibling.
"""
import os,json,time
from collections import Counter
from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.completed_bars import IncrementalBarWindow
from trader.compact_core_v4.decision_inputs import bind_completed_bar
from trader.compact_core_v4.kr_ws_volume import native_volume_proof
from trader.compact_core_v4.kr_entry_advisory import evaluate_kr_entry_advisory
from trader.compact_core_v4.kr_pb1_native_proposal import propose_pb1_protection
from trader.kr.paper_stop36_policy import evaluate_kr_pb1_paper_stop36
from trader.settlement.schema import applications,evidence
from tests.compact_core_v4.test_kr_ws_volume import DailyFixture
from test_cc_v4_kodex_prior_unit_profile_0102 import KRUnitProfile
from test_kr_session_gate import at
import test_kr_session_runtime as kr

class NativeSoftState(KRUnitProfile):
    target="005930"
    def position(self,s):
        p=super().position(s)
        return p|dict(qty=20,orderable_qty=20) if s==self.target else p
    def holdings(self,q):
        qty=lambda s:20 if s==self.target else 10
        return verify_holdings(scope=self.scope,broker_rows=(BrokerHolding(self.scope,"122630",q,q),)+
            tuple(BrokerHolding(self.scope,s,qty(s),qty(s)) for s in self.held),
            ledger_rows=(OwnershipWitness(self.scope,"122630","KR_INFINITE","c3",q),)+
            tuple(OwnershipWitness(self.scope,s,"PB1",self.life[s],qty(s)) for s in self.held),
            broker_snapshot_complete=True,ledger_scope_verified=True)
    def setup_source(self):
        self.now=at(9,38,day=self.scope.trading_date)
        with self.engine.begin() as db:
            c=self.g.custody
            self.assertEqual(1,db.execute(c.update().where(c.c.market=="KR",c.c.account==self.account,c.c.symbol==self.target).values(holding=20,orderable=20)).rowcount)
            l=self.rt._inbox.lanes
            self.assertEqual(1,db.execute(l.update().where(l.c.key==self.rt._inbox.key(self.scope,Lane.ENTRY)).values(capacity=8)).rowcount)
        self.hp=self.holdings(66)
        self.subs=[NativeSubscription(s) for s in sorted(set(self.held)|set(self.entries)|{"122630"})]
        self.wire_start(self.rt,self.subs)
        for s in self.held:
            if s==self.target:continue
            c=self.wire_claim(s,100,Lane.PB1_PROTECTION)
            self.assertEqual("KR_NATIVE_PROTECTION_NOT_TRIGGERED",kr.KRRuntimeProtection.reserve(self,c,"held-"+s).status)
        daily=DailyFixture([dict(date=self.scope.trading_date-timedelta(days=i),volume=10000+i) for i in range(1,51)])
        self.entry_out=[]
        for s in self.entries:
            start=at(9,day=self.scope.trading_date);source="KIS_FHKST03010200"
            w=IncrementalBarWindow(self.scope,s,source,"minute-native",session_open=start)
            for i in range(38):
                t=start+timedelta(minutes=i);end=t+timedelta(minutes=1)
                px=Decimal(40 if i<30 else 20+i%8)
                raw=dict(timestamp=t.isoformat(),open=str(px),high=str(px+Decimal(".1")),low=str(px-1),close=str(px),volume=100 if i<30 else 180)
                bar=adapt_verified_bar(raw,scope=self.scope,symbol=s,source=source,generation="minute-native",local_sequence=i,
                    observed_at=end,session_open=start,session_close=start+timedelta(minutes=390),verified_native_scope=True)
                self.assertEqual("ADDED",w.add(bar))
            self.assertEqual(self.now,end)
            self.assertEqual(("QUEUED",),self.rt.offer_bars(((bar,w.snapshot()),)))
            item,=bind_completed_bar(bar,w.snapshot(),self.work)
            if s==self.entries[0]:
                c=self.rt.claim_next(Lane.ENTRY,term=1);self.assertEqual(("CLAIMED",s),(c.status,c.claim.item.event.symbol))
                self.assertEqual(item,c.claim.item)
            self.assertEqual(1,self.receive(self.packet(s,25,24,25,19)).unrouted)
            q,vol=native_volume_proof(self.gate,self.scope,s,now=self.now,max_age=timedelta(seconds=3),
                bars=daily,entry_style="ENTRY_PULLBACK",daily_source="fixture-native-prior",trigger_ok=True)
            self.assertIsNotNone(q);self.assertEqual("VERIFIED",vol["confirmation_state"])
            d=evaluate_kr_entry_advisory(item,quote=q,now=self.now,style="ENTRY_PULLBACK",vwap=float(q.native_weighted_average),
                vwap_verified=True,pivot=40.0,trigger_ok=True,setup_ok=True,order_price=float(q.ask),native_price_field="ask")
            self.assertEqual(("READY_SHADOW",True),(d["state"],d["not_order_authorization"]));self.entry_out.append(d["state"])
        self.assertEqual(8,len(self.entry_out))
        with self.engine.connect() as db:
            e=self.rt._inbox.events;states=Counter(db.execute(sa.select(e.c.state).where(e.c.lane_key==self.rt._inbox.key(self.scope,Lane.ENTRY))).scalars())
            self.assertEqual({"CLAIMED":1,"PENDING":7},dict(states))
    def snapshot(self):
        tables=(self.g.actions,self.g.attempts,self.g.reservations,self.g.dispatch_journal,self.g.ack_bindings,
            self.g.receipts,self.g.custody,self.buy.cash,applications,evidence)
        with self.engine.connect() as db:
            return {t.name:[dict(x) for x in db.execute(sa.select(t).order_by(*t.primary_key.columns)).mappings()] for t in tables}
    def advisory(self,round_id,mark,prior_meta):
        self.now+=timedelta(seconds=1)
        claim=self.wire_claim(self.target,mark,Lane.PB1_PROTECTION)
        event=claim.item.event;position=self.position(self.target)
        self.assertEqual({},position["position_meta"])
        p=position|{"position_meta":dict(prior_meta)}
        expected=evaluate_kr_pb1_paper_stop36(p,mark=float(mark),env="practice",strategy_owner="pb1_pullback_close",tick_id=round_id)
        readonly=propose_pb1_protection(claim.item,holdings=self.hp,position=p,contract=self.contract(self.target),stage_states={},
            native_tick_id=round_id,native_mark=float(mark),native_price_field="bid",now=self.now,max_quote_age=timedelta(seconds=30),
            verified_quote_owner=True,verified_native_policy=True,verified_stage_state=True,unresolved_sell=False,other_safety_exit=False,order_type="MARKET")
        self.assertEqual(expected.sell_qty,readonly.proof.qty if readonly.proof else 0)
        # Actual current runtime receives no reconstructed position metadata.
        # Only proofless current fixture original position and explicit round.
        out=kr.KRRuntimeProtection.reserve(self,claim,"soft-"+str(event.sequence)+"-"+str(event.generation),
            position=position,native_tick_id=round_id)
        self.assertEqual(("KR_NATIVE_PROTECTION_NOT_TRIGGERED",0),(out.status,out.qty))
        with self.engine.connect() as db:
            e=self.rt._inbox.events
            row=db.execute(sa.select(e).where(e.c.identity==claim.identity)).mappings().one()
            self.assertEqual(("NO_ORDER","KR_NATIVE_PROTECTION_NOT_TRIGGERED",None,None),(row["state"],row["no_order_reason"],row["token"],row["term"]))
            self.assertNotIn("kr_paper_stop36",str(row["payload"]));self.assertNotIn(round_id,str(row["payload"]))
        print("V4_KR_SOFT_OBS "+json.dumps(dict(n=self.n,round=round_id,mark=mark,expected_count=expected.soft_breach_count,
            read_only_qty=expected.sell_qty,actual_qty=out.qty,native_generation=event.generation,native_sequence=event.sequence,retained_counter=False)),flush=True)
        return expected.update_meta,event
    def test_state(self):
        self.setup_source();before=self.snapshot()
        first,e1=self.advisory("source-round-1",97,{})
        again,e2=self.advisory("source-round-1",97,first)
        self.assertEqual(1,first["kr_paper_stop36_breach_ticks"]);self.assertEqual(1,again["kr_paper_stop36_breach_ticks"])
        self.assertEqual(before,self.snapshot())
        old_owner=self.s.owner;self.assertTrue(self.s.stop());self.restart()
        self.wire_start(self.rt,self.subs,term=2)
        self.assertFalse(self.gate.is_current(old_owner));self.assertFalse(self.gate.is_event_current(old_owner,e2))
        self.assertTrue(self.gate.is_current(self.s.owner))
        second,e3=self.advisory("source-round-2",97,again)
        self.assertEqual(2,second["kr_paper_stop36_breach_ticks"])
        # Read-only independent recovery branch starts again from the original
        # first state; a hypothetical eligible half was not executed.
        recovered,e4=self.advisory("source-round-recovered",98,first)
        new,e5=self.advisory("source-round-after-recovery",97,recovered)
        self.assertEqual((0,1),(recovered["kr_paper_stop36_breach_ticks"],new["kr_paper_stop36_breach_ticks"]))
        self.assertEqual(before,self.snapshot())
        self.assertEqual(0,self.count(self.g.actions));self.assertEqual(0,self.count(self.g.attempts))
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(self.g.dispatch_journal))
        self.assertEqual(0,self.count(applications));self.assertEqual(0,self.count(evidence))
        self.sibling();self.settle_sibling()
        self.assertEqual(1,self.count(applications));self.assertEqual(2,self.count(evidence));self.assertEqual(2,self.count(self.g.receipts))
        with self.engine.connect() as db:
            rows={r["symbol"]:r["holding"] for r in db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.account==self.account)).mappings()}
            self.assertEqual(20,rows[self.target]);self.assertEqual(0,rows["086280"])
            self.assertTrue(all(rows[s]==10 for s in self.held if s not in (self.target,"086280")))
            app=db.execute(sa.select(applications)).mappings().one();self.assertEqual((10,Decimal(940)),(app["applied_qty"],app["applied_notional"]))
        print("V4_KR_SOFT_STATE "+json.dumps(dict(n=self.n,observations=5,entry_advisers=len(self.entry_out),target_fake=0,
            sibling_fake=1,sibling_gross="940",target_holding=20,old_owner_retired=True,metadata_not_injected=True,order_authority=False)),flush=True)
