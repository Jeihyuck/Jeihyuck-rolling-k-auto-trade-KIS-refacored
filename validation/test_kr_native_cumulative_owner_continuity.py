"""Validation only: actual KR native same-owner volume continuity before BUY reserve."""
from datetime import timedelta
from decimal import Decimal
import json,os,time,unittest
import sqlalchemy as sa

import test_kr_session_runtime as original
from test_kr_session_gate import at
from tests.compact_core_v4.test_native_ws_ingress import ack,kr_trade
from tests.compact_core_v4.test_kr_ws_volume import DailyFixture
from trader.compact_core_v4.completed_bars import IncrementalBarWindow
from trader.compact_core_v4.decision_events import DecisionWorkset,Lane
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.native_ws_ingress import NativeWSIngress,NativeSubscription
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSOwner,WSPhase
from trader.compact_core_v4.kr_ws_volume import native_volume_proof
from trader.compact_core_v4.kr_ack_evidence import KRBuyOrderWitness,RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence

MODES=("decrease-default","decrease-explicit","increase-default","increase-explicit","repeat-explicit",
       "invalid-prior","prior-date","foreign-symbol","new-generation","regression-recovery","reopen")

class KRVolumeContinuity(unittest.TestCase):
    setUp=original.KRRuntimeProtection.setUp
    tearDown=original.KRRuntimeProtection.tearDown
    count=original.KRRuntimeProtection.count
    connect=original.KRRuntimeProtection.connect
    restart=original.KRRuntimeProtection.restart
    position=original.KRRuntimeProtection.position
    contract=original.KRRuntimeProtection.contract
    reserve=original.KRRuntimeProtection.reserve
    arm=original.KRRuntimeProtection.arm
    target="000660";sibling="086280"

    def extend(self,n):
        # Exact original isolated holdings/account writer, additional fixture
        # symbols explicitly seeded like original setUp, not broker auth.
        self.held=("005930",self.sibling)+tuple(str(300000+i) for i in range(n-2))
        self.candidates=(self.target,)+tuple(str(100000+i) for i in range(1,8))
        self.work=DecisionWorkset(self.scope,frozenset(self.held),frozenset({"122630"}),
            frozenset(self.candidates),frozenset(self.candidates))
        self.rt.metadata.drop_all(self.engine)
        self.rt=self.connect();self.rt.metadata.create_all(self.engine)
        self.rt._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        self.rt._inbox.initialize(self.scope,Lane.ENTRY,capacity=8,term=1)
        self.rt._inbox.initialize(self.scope,Lane.INFINITE_PROTECTION,capacity=4,term=1)
        with self.engine.begin() as c:
            for s in self.held[2:]:
                c.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol=s,snapshot_id="snap",holding=10,orderable=10,uncertain=False))
                c.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch=self.scope.epoch,owner="PB1",lifecycle="c-"+s,symbol=s))
            for s in self.candidates[1:]:
                c.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol=s,snapshot_id="snap",holding=0,orderable=0,uncertain=False))
                c.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch=self.scope.epoch,owner="PB1",lifecycle="new-"+s,symbol=s))
        scopes=(("005930","c1","PB1",10),(self.sibling,"c2","PB1",10),("122630","c3","KR_INFINITE",66))+tuple((s,"c-"+s,"PB1",10) for s in self.held[2:])
        self.hp=verify_holdings(scope=self.scope,
            broker_rows=tuple(BrokerHolding(self.scope,s,q,q) for s,_,_,q in scopes),
            ledger_rows=tuple(OwnershipWitness(self.scope,s,o,c,q) for s,c,o,q in scopes),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.assertEqual(frozenset(self.held),self.hp.pb1_symbols)
        self.assertEqual(frozenset({"122630"}),self.hp.infinite_symbols)

    def opening(self):
        start=at(9,day=self.scope.trading_date)
        windows={s:IncrementalBarWindow(self.scope,s,"KIS_FHKST03010200","minutes",session_open=start) for s in self.candidates}
        for i in tuple(range(6,29))+tuple(range(30,38)):
            t=start+timedelta(minutes=i);self.now=t+timedelta(minutes=1)
            px=Decimal(40 if i<35 else 20+i%8)
            for s,w in windows.items():
                row=dict(timestamp=t.isoformat(),date=t.date().isoformat(),time=t.strftime("%H%M%S"),
                    open=str(px),high=str(px+Decimal(".1")),low=str(px-1),close=str(px),volume=100 if i<30 else 180)
                bar=adapt_verified_bar(row,scope=self.scope,symbol=s,source="KIS_FHKST03010200",generation="minutes",
                    local_sequence=i,observed_at=self.now,session_open=start,session_close=at(15,30,day=self.scope.trading_date),
                    verified_native_scope=True)
                self.assertIsNotNone(bar);self.assertEqual("ADDED",w.add(bar))
                self.assertEqual(("QUEUED",) if i==37 else (),self.rt.offer_bars(((bar,w.snapshot()),)))
        self.assertEqual(at(9,38,day=self.scope.trading_date),self.now)
        self.assertEqual(8,self.count(self.rt._inbox.events))
        c=self.rt.claim_next(Lane.ENTRY,term=1)
        self.assertEqual("CLAIMED",c.status);self.assertEqual(self.target,c.claim.item.event.symbol)
        return c.claim

    def owner_start(self,term):
        self.owner=WSOwner(self.scope,"fixture","g"+str(term),term)
        self.assertTrue(self.gate.acquire(self.owner,phase=WSPhase.TRADE_AM,subscriber_enabled=True,
            native_network_allowed=True,verified_owner=True))
        self.ingress=NativeWSIngress(self.gate,self.owner,[NativeSubscription(s) for s in self.held+self.candidates])
        for s in self.held+self.candidates:
            self.assertTrue(self.ingress.record_sent(self.owner,"H0STCNT0",s))
            self.assertEqual("ACK",self.ingress.ingest(self.owner,ack("H0STCNT0",s),received_at=self.now).status)
        self.assertTrue(self.rt._native_quote_fence.bind(self.gate,self.owner))

    def frame(self,s,volume,*,mark=25,day=None):
        f=kr_trade(s).split("^");f[1]=self.now.strftime("%H%M%S");f[2]=str(mark)
        f[6]="19" if mark==25 else str(mark);f[10]=str(mark);f[11]=str(mark-1 if mark==25 else mark)
        f[13]=str(volume);f[33]=(day or self.scope.trading_date).strftime("%Y%m%d")
        return self.ingress.ingest(self.owner,"0|H0STCNT0|1|"+"^".join(f),received_at=self.now)

    def read_trade(self,s,vol,**kw):
        r=self.frame(s,vol,**kw);self.assertEqual("TRADE",r.status);q,=r.quotes
        self.assertEqual(s,q.event.symbol)
        self.assertEqual(self.owner.generation,q.event.generation)
        return q

    def target_rows(self):
        with self.engine.connect() as db:
            tables=(self.buy.reserved,self.g.attempts,self.g.dispatch_journal,self.g.receipts)
            # Exact target attempt references: native receive/dispatch never
            # happen in this diagnostic (only possible cash reservation).
            return [list(db.execute(sa.select(t).where(t.c.attempt_id=="volume")).mappings()) for t in tables]

    def sibling_fill(self):
        q=self.read_trade(self.sibling,20000,mark=94)
        self.assertEqual(("QUEUED",),self.rt.offer_quote(q))
        c=self.rt.claim_next(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("CLAIMED",c.status);self.assertEqual(self.sibling,c.claim.item.event.symbol)
        t0=time.perf_counter_ns()
        out=self.reserve(c.claim,"sibling",contract=None,verified_stage_state=False)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",10,"SELL:HARD_STOP:FULL_EXIT"),(out.status,out.qty,out.identity.action))
        p=self.arm(out,self.sibling);self.assertIsNotNone(p)
        t=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(p,t,verified_fresh_quote=True))
        boundary_ms=(time.perf_counter_ns()-t0)/1e6
        self.assertEqual(["sibling"],t.requests)
        with self.engine.connect() as db:
            j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="sibling")).mappings().one()
        odno="0000000456"
        ack_obj=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":odno}})
        a=dict(identity=out.identity,symbol=self.sibling,attempt_id="sibling",client_key="client-sibling")
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(**a,receipt=ack_obj))
        for filled in (4,10):
            row=dict(pdno=self.sibling,sll_buy_dvsn_cd="01",ord_dvsn_cd="01",ord_qty="10",
                tot_ccld_qty=str(filled),tot_ccld_amt=str(filled*94),avg_prvs="94",odno=odno,
                ord_dt=self.scope.trading_date.strftime("%Y%m%d"),ord_tmd=self.now.strftime("%H%M%S"),
                market="J",rmn_qty=str(10-filled),cncl_cfrm_qty="0",rjct_qty="0")
            book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
                True,True,"fixture-book-"+str(filled),1,(row,),raw_rows_digest((row,)))
            d=self.rt.receipts.receive_sell(**a,broker_order_no=odno,book=book)
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        with self.engine.connect() as db:
            app=db.execute(sa.select(applications)).mappings().one()
            self.assertEqual((10,Decimal(940)),(app["applied_qty"],app["applied_notional"]))
            self.assertEqual(0,db.execute(sa.select(self.g.custody.c.holding).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol==self.sibling)).scalar_one())
        self.assertEqual(2,self.count(evidence))
        return boundary_ms

    def test_continuity(self):
        n=int(os.environ["KR_VOLUME_LOAD"]);mode=os.environ["KR_VOLUME_MODE"]
        self.assertIn(mode,MODES);self.assertIn(n,(5,10,15))
        self.extend(n)
        start=time.perf_counter_ns()
        claim=self.opening();self.gate=ScopedWSOwner();self.owner_start(1)
        first=None; prior_for_explicit=None; rejected_prior=False; reopened=False; replacement=False
        if mode=="prior-date":
            r=self.frame(self.target,13000,day=self.scope.trading_date-timedelta(days=1))
            self.assertEqual("NO_VERIFIED_TRADE",r.status);rejected_prior=True
        elif mode=="foreign-symbol":
            first=self.read_trade(self.candidates[1],13000)
        else:
            vol=12000 if mode.startswith("increase") else 12345 if mode=="repeat-explicit" else 0 if mode=="invalid-prior" else 13000
            first=self.read_trade(self.target,vol)
            if mode=="invalid-prior":self.assertIsNone(first.native_cumulative_volume)
            else:self.assertEqual(Decimal(vol),first.native_cumulative_volume)
        self.now+=timedelta(seconds=1)
        if mode=="new-generation":
            old=self.owner
            self.assertTrue(self.gate.retire(old,verified_disconnect=True))
            self.assertFalse(self.gate.is_event_current(old,first.event))
            self.owner_start(2);replacement=True
        latest=self.read_trade(self.target,12345)
        if mode=="regression-recovery":
            lower=latest
            self.now+=timedelta(seconds=1)
            latest=self.read_trade(self.target,13500)
            self.assertLess(lower.native_cumulative_volume,first.native_cumulative_volume)
            self.assertLess(lower.event.source_at,latest.event.source_at)
        if first is not None and not replacement and first.event.symbol==self.target:
            self.assertLess(first.event.source_at,latest.event.source_at)
            self.assertEqual(first.event.generation,latest.event.generation)
            self.assertTrue(self.gate.is_event_current(self.owner,first.event))
        if mode=="reopen":
            self.restart()
            self.assertTrue(self.rt._native_quote_fence.bind(self.gate,self.owner))
            reopened=True
        # Every other candidate has one genuine same-owner current source
        # frame; no prospective BUY authorization fabricated.
        for s in self.candidates[1:]:
            if mode=="foreign-symbol" and s==self.candidates[1]:continue
            self.read_trade(s,12345)
        daily=DailyFixture([dict(date=self.scope.trading_date-timedelta(days=i),volume=10000+i) for i in range(1,51)])
        proof_args=dict(now=self.now,max_age=timedelta(seconds=3),bars=daily,entry_style="ENTRY_PULLBACK",
            daily_source="fixture-native-prior",trigger_ok=True)
        q,fallback=native_volume_proof(self.gate,self.scope,self.target,**proof_args)
        self.assertIs(q,latest);self.assertEqual("VERIFIED",fallback["confirmation_state"])
        if mode.endswith("explicit"):
            prior_for_explicit=first.native_cumulative_volume
            q,prior_proof=native_volume_proof(self.gate,self.scope,self.target,previous_cumulative=prior_for_explicit,**proof_args)
            self.assertIs(q,latest)
            if mode=="decrease-explicit":
                self.assertEqual(("FAILED","cumulative_volume_decreased"),(prior_proof["confirmation_state"],prior_proof["failure_reason"]))
            else:self.assertEqual("VERIFIED",prior_proof["confirmation_state"])
        ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"PB1","new","BUY_ENTRY:ENTRY",self.scope.trading_date)
        args=dict(identity=ident,attempt_id="volume",client_order_key="key-volume",qty=2,limit_price=Decimal(25),
            fee_buffer=Decimal(1),currency="KRW",writer_term=1,cash_snapshot_id="cash",custody_snapshot_id="snap",
            verified_fresh_cash=True,verified_entry_authorized=True,gate=self.gate,bars=daily,style="ENTRY_PULLBACK",
            daily_source="fixture-native-prior",verified_daily_source=True,pivot=40.0,trigger_ok=True,setup_ok=True,
            max_quote_age=timedelta(seconds=3),policy_witness="fixture-policy-v1",kr_order_witness=KRBuyOrderWitness("portfolio-A","LIMIT",True))
        if prior_for_explicit is not None:args["previous_cumulative"]=prior_for_explicit
        t0=time.perf_counter_ns()
        out=self.rt.reserve_verified_entry(claim,**args)
        reserve_ms=(time.perf_counter_ns()-t0)/1e6
        linked=mode!="decrease-explicit"
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED" if linked else "KR_WS_VOLUME_PROOF_NOT_VERIFIED",out.status)
        target_before=self.target_rows()
        self.assertEqual([int(linked),int(linked),0,0],[len(x) for x in target_before])
        self.assertEqual(0,self.count(applications));self.assertEqual(0,self.count(evidence))
        e=self.rt._inbox.events
        with self.engine.connect() as db:
            target_state=db.execute(sa.select(e.c.state).where(e.c.identity==claim.identity)).scalar_one()
            peers=db.execute(sa.select(sa.func.count()).select_from(e).where(e.c.state=="PENDING")).scalar_one()
        self.assertEqual("DONE" if linked else "CLAIMED",target_state);self.assertEqual(7,peers)
        # Independent healthy sibling protective SELL exactly partial/full/replay;
        # all other original held subscriptions retain current quotes only.
        for s in self.held:
            if s!=self.sibling:self.read_trade(s,20000,mark=100)
        sibling_ms=self.sibling_fill()
        self.assertEqual(target_before,self.target_rows())
        self.assertEqual(1,self.count(applications));self.assertEqual(2,self.count(evidence))
        print("KR_CUMULATIVE_OWNER_BASELINE "+json.dumps(dict(load=n,candidates=8,mode=mode,first_symbol=None if first is None else first.event.symbol,
            first_volume=None if first is None or first.native_cumulative_volume is None else str(first.native_cumulative_volume),
            latest_volume=str(latest.native_cumulative_volume),source_scope_same=bool(first and first.event.symbol==self.target and not replacement),
            old_day_rejected=rejected_prior,generation_replaced=replacement,runtime_reopened_same_gate=reopened,
            explicit_prior=None if prior_for_explicit is None else str(prior_for_explicit),default_proof=fallback["confirmation_state"],
            reserve=out.status,target_reservation=int(linked),target_post=0,target_receipt=0,peers_pending=peers,
            sibling_fake_sell=1,sibling_qty=10,sibling_gross=940,sibling_receipts=2,duplicate=0,
            reserve_ms=reserve_ms,sibling_ms=sibling_ms,whole_ms=(time.perf_counter_ns()-start)/1e6,
            synthetic_source=True,real_orders=0),sort_keys=True))
