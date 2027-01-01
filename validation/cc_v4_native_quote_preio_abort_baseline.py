"""#697 original pre-I/O certificate boundary, current exact V4 baseline.

No new durable abort marker, no clearing or repair of uncertain claims.
Existing original native fixture, actual fake WS owner and transport only,
PG isolated 5/10/15 holdings. Genuine runtime/pool reopen and fresh owner;
not executable operating restart or broker I/O.
"""
import os,sys,json,time
from datetime import timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo
import unittest
import sqlalchemy as sa
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["CC_V4_ISOLATED_PG"]=="1" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["DRY_RUN"]=="1"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.us_hard_stop_protection import evaluate_us_hard_stop
from trader.compact_core_v4.us_runner_stage_ledger import read_runner_stages
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence
from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture
import test_native_quote_runtime_bridge as bridge
import test_us_runner_quote_refresh as us_fixture
import test_us_session_runtime as receipts
import test_isolated_ws_supervisor as wire
import test_kr_pb1_full_protection_scaling as kr_fixture
N=int(os.environ["QUOTE_ABORT_LOAD"]);assert N in (5,10,15)
MODES=("expiry","generation","lost_permit","after_send")
def marker(x):print("V4_QUOTE_PREIO_ABORT_BASELINE "+json.dumps(x,sort_keys=True,separators=(",",":")),flush=True)

class Common:
    def target_state(self,ident,attempt,symbol,eventid):
        g=self.g;rt=self.rt
        with self.engine.connect() as db:
            out={}
            for tab,pred in ((g.actions,g.actions.c.action_key==ident.action_key),(g.attempts,g.attempts.c.attempt_id==attempt),
                (g.reservations,g.reservations.c.attempt_id==attempt),(g.dispatch_journal,g.dispatch_journal.c.attempt_id==attempt),
                (g.ack_bindings,g.ack_bindings.c.attempt_id==attempt),(g.receipts,g.receipts.c.attempt_id==attempt),
                (g.cancel_proofs,g.cancel_proofs.c.attempt_id==attempt),(g.local_no_send,g.local_no_send.c.attempt_id==attempt),
                (rt._sell.outcomes,rt._sell.outcomes.c.attempt_id==attempt),
                (rt._inbox.events,rt._inbox.events.c.identity==eventid),
                (g.custody,sa.and_(g.custody.c.market==ident.market,g.custody.c.account==ident.account_id,g.custody.c.symbol==symbol))):
                out[tab.name]=tuple(dict(r) for r in db.execute(sa.select(tab).where(pred)).mappings())
            return out
    def assert_pending(self,ident,attempt,symbol):
        g=self.g
        with self.engine.connect() as db:
            a=db.execute(sa.select(g.actions).where(g.actions.c.action_key==ident.action_key)).mappings().one()
            t=db.execute(sa.select(g.attempts).where(g.attempts.c.attempt_id==attempt)).mappings().one()
            r=db.execute(sa.select(g.reservations).where(g.reservations.c.attempt_id==attempt)).mappings().one()
            j=db.execute(sa.select(g.dispatch_journal).where(g.dispatch_journal.c.attempt_id==attempt)).mappings().one()
            self.assertEqual((attempt,"UNRESOLVED",False,None,False,0,"POSSIBLE_SEND"),
                (a["active_attempt_id"],t["attempt_state"],t["authoritative"],t["cumulative_filled_qty"],r["terminal"],r["filled"],j["status"]))
            for table in (g.ack_bindings,g.receipts,g.cancel_proofs,g.local_no_send):
                self.assertIsNone(db.execute(sa.select(table.c.attempt_id).where(table.c.attempt_id==attempt).limit(1)).scalar_one_or_none())
    def stop_and_reopen(self):
        # Physically retire the exact old scope, retain same durable registry,
        # then recreate runtime/engine pool and acquire distinct generation.
        old=self.s.owner;self.s.stop()
        self.engine.dispose()
        self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        self.rt=self.fresh_runtime()
        self.wire_start(self.rt,self.subs,term=2)
        self.assertNotEqual(old.generation,self.s.owner.generation);self.assertEqual(2,self.s.owner.term)
    def boundary(self,mode,permit,arm,ident,symbol,attempt,eventid):
        original=self.target_state(ident,attempt,symbol,eventid);self.assert_pending(ident,attempt,symbol)
        self.assertEqual(0,self.count(applications))
        f=FakeTransport("after_send" if mode=="after_send" else "ok")
        if mode=="expiry":self.now+=timedelta(seconds=31 if ident.market=="KR" else 15)
        if mode=="generation":self.s.gate.quarantine(self.s.owner)
        if mode=="lost_permit":
            self.stop_and_reopen()
            status=self.rt.dispatch_sell_fake(permit,f,verified_fresh_quote=True)
            self.assertEqual("PERMIT_INVALID_OR_SPENT",status)
        elif mode=="after_send":
            with self.assertRaises(RuntimeError):self.rt.dispatch_sell_fake(permit,f,verified_fresh_quote=True)
            status="TRANSPORT_EXCEPTION_AFTER_FAKE_REQUEST"
        else:
            status=self.rt.dispatch_sell_fake(permit,f,verified_fresh_quote=True)
            self.assertIn(status,("FINAL_KR_QUOTE_FENCED","FINAL_NATIVE_QUOTE_FENCED","FINAL_PREIO_FENCED"))
        self.assertEqual([attempt] if mode=="after_send" else [],f.requests)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,f,verified_fresh_quote=True))
        self.assert_pending(ident,attempt,symbol);self.assertEqual(original,self.target_state(ident,attempt,symbol,eventid))
        if mode!="lost_permit":self.stop_and_reopen()
        self.assertEqual(original,self.target_state(ident,attempt,symbol,eventid))
        self.assertIsNone(arm());self.assert_pending(ident,attempt,symbol)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,f,verified_fresh_quote=True))
        self.assertEqual([attempt] if mode=="after_send" else [],f.requests)
        # Existing exact unarmed/local no-send and balance-only evidence cannot
        # treat an armed stale/unknown attempt as an authoritative abort.
        client=original[self.g.reservations.name][0]["client_key"]
        no_send="NOT_APPLICABLE_US_UNARMED_KR_ONLY"
        if ident.market=="KR":
            no_send=self.rt.retire_unarmed_pretrade_no_send(identity=ident,symbol=symbol,attempt_id=attempt,client_key=client)
            self.assertEqual("LOCAL_NO_SEND_EXTERNAL_EVIDENCE_PRESENT",no_send)
        balance=self.rt.retire_balance_no_send(identity=ident,symbol=symbol,attempt_id=attempt,client_key=client)
        self.assertEqual("BALANCE_NO_SEND_JOURNAL_UNPROVEN",balance)
        self.assertEqual(original,self.target_state(ident,attempt,symbol,eventid))
        return original,status,len(f.requests),no_send,balance
    def check_independent_economics(self,attempt,qty,gross,symbol):
        self.assertEqual(1,self.count(self.g.ack_bindings))
        with self.engine.connect() as db:
            app=db.execute(sa.select(applications)).mappings().one()
            self.assertEqual((qty,Decimal(gross),qty),(app["applied_qty"],app["applied_notional"],app["priced_qty"]))
            ev=db.execute(sa.select(evidence)).mappings().all()
            self.assertEqual(2,len(ev))
            rows=db.execute(sa.select(self.g.receipts.c.state).where(self.g.receipts.c.attempt_id==attempt)).scalars().all()
            self.assertEqual(["APPLIED","APPLIED"],rows)
            r=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market==self.rt._scope.market,
                self.g.custody.c.account==self.account,self.g.custody.c.symbol==symbol)).mappings().one()
            self.assertEqual((0,0),(r["holding"],r["orderable"]))

class US(Common,us_fixture.RunnerRefresh):
    count=__import__("test_buy_cash_gate").BuyCashGateTest.count
    def fresh_runtime(self):
        old=self.rt
        return IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=old._gate.window,workset=self.work,clock=lambda:self.now,writer_term=1)
    def quote_for(self,symbol,price):
        old=self.sym;self.sym=symbol
        try:return self.claim(price)
        finally:self.sym=old
    def hard(self,symbol,attempt):
        c=self.quote_for(symbol,"93")
        scope=self.rt._scope
        _,a=hard_fixture(scope,mark=93,symbol=symbol,cycle="cycle-"+symbol);a.pop("now");a["holdings"]=self.hp
        d=evaluate_us_hard_stop(c.item,now=self.now,**a);self.assertEqual(10,d.sell_qty)
        ident=SemanticActionIdentity("practice",self.account,"US",scope.epoch,"US_STANDARD","cycle-"+symbol,"SELL:HARD_STOP_FULL_EXIT",scope.trading_date)
        out=self.rt.reserve_hard_stop(c,**a,identity=ident,attempt_id=attempt,client_order_key="key-"+attempt,writer_term=1,
            custody_snapshot_id="snap",verified_fresh_custody=True)
        return out,ident,c
    def exercise(self,mode):
        self.start(N)
        try:
            self.subs=[NativeSubscription(s,"NASDAQ") for s in self.symbols]
            self.reserve();p=self.arm();self.assertIsNotNone(p)
            target=self.sym;ident=self.ident;attempt="runner";eid=self.old.identity
            t=time.perf_counter();original,status,posts,no_send,balance=self.boundary(mode,p,self.arm,ident,target,attempt,eid)
            self.now+=timedelta(seconds=1)
            with self.engine.connect() as db:
                pos=self.inputs["position"]
                stage=read_runner_stages(db,self.g,scope=self.rt._scope,symbol=target,cycle=pos["position_cycle_id"],
                    native_lifecycle=pos["position_lifecycle_id"],portfolio_epoch=pos["portfolio_epoch_id"],contract_sha=ident.action_instance,
                    outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events)
            self.assertEqual("ACTIVE_ORDER",stage.partial)
            # Fresh same-cycle hard stop qty10 cannot overrun unresolved runner5.
            blocked,hi,hc=self.hard(target,"blocked-hard")
            self.assertEqual("INSUFFICIENT_UNRESERVED_CUSTODY",blocked.status)
            self.assertEqual(original,self.target_state(ident,attempt,target,eid))
            sibling=self.symbols[1];other,oi,oc=self.hard(sibling,"healthy")
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",other.status)
            permit=self.rt.arm_sell(identity=oi,symbol=sibling,attempt_id="healthy",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
            self.assertIsNotNone(permit);f=FakeTransport()
            self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(permit,f,verified_fresh_quote=True))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,f,verified_fresh_quote=True))
            self.assertEqual(["healthy"],f.requests)
            self.assertEqual("ACK_BOUND_NO_DISPATCH",receipts.ack(self.rt,oi,sibling,"healthy","key-healthy","321","SELL"))
            for qty in (4,10):
                obs=receipts.receipt(oi,"key-healthy","321","SELL",10,qty,"93")
                d=self.rt.receipts.receive(identity=oi,symbol=sibling,attempt_id="healthy",observation=obs,authoritative_fill=True)
                self.assertEqual("APPLIED",self.rt.receipts.drain(d));self.assertEqual("APPLIED",self.rt.receipts.drain(d))
            self.check_independent_economics("healthy",10,"930",sibling)
            self.assertEqual(original,self.target_state(ident,attempt,target,eid))
            self.assert_pending(ident,attempt,target)
            marker(dict(market="US",holdings=N,case=mode,boundary=status,target_fake=posts,stored="POSSIBLE_SEND",
                target_stage=stage.partial,fresh_target_qty=10,fresh_target_status=blocked.status,
                sibling_fake=1,sibling_qty=10,sibling_gross="930",duplicate=0,new_runtime_owner=2,target_exact_rows_unchanged=True,
                local_repair=no_send,balance_repair=balance,elapsed_ms=(time.perf_counter()-t)*1000))
        finally:self.end()

class KR(Common,bridge.BridgeFixture,unittest.TestCase):
    count=__import__("test_buy_cash_gate").BuyCashGateTest.count
    def fresh_runtime(self):
        from test_kr_session_gate import window
        return IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,protection_window=window(self.scope,"protection_day"),
            entry_window=window(self.scope),workset=self.work,clock=lambda:self.now,writer_term=1)
    def claim(self,symbol,price):
        receipt=self.now-timedelta(seconds=1)
        frame=bridge.kr_trade(symbol,str(price)).replace("^100000^","^"+receipt.strftime("%H%M%S")+"^")
        self.assertEqual(1,self.receive(frame).queued);self.assertEqual("QUEUED",self.bridge.dispatch_one(symbol))
        r=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1);self.assertEqual("CLAIMED",r.status)
        self.assertEqual(symbol,r.claim.item.event.symbol);return r.claim
    def reserve(self,symbol,price,seq,**changes):
        c=self.claim(symbol,price);args=kr_fixture.KRFullProtectionScaling.native(self,symbol,price,seq)|changes
        return self.rt.reserve_pb1_protection(c,**args),c,args
    def arm(self,out,symbol):
        return self.rt.arm_sell(identity=out.identity,symbol=symbol,attempt_id=out.attempt_id,writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
    def exercise(self,mode):
        kr_fixture.KRFullProtectionScaling.setup_case(self,N)
        try:
            self.subs=[NativeSubscription(s) for s in self.symbols];self.wire_start(self.rt,self.subs)
            target=self.symbols[0];out,c,args=self.reserve(target,108,1)
            self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",2,"SELL:KR_TAKE_PROFIT_TP1:KR_US_TP1"),(out.status,out.qty,out.identity.action))
            p=self.arm(out,target);self.assertIsNotNone(p)
            ident=out.identity;attempt=out.attempt_id;eid=c.identity;t=time.perf_counter()
            original,status,posts,no_send,balance=self.boundary(mode,p,lambda:self.arm(out,target),ident,target,attempt,eid)
            self.now+=timedelta(seconds=1)
            blocked,bc,_=self.reserve(target,94,2,contract=None,verified_stage_state=False)
            self.assertEqual("KR_NATIVE_UNRESOLVED_SELL",blocked.status)
            self.assertEqual(original,self.target_state(ident,attempt,target,eid))
            sibling=self.symbols[1];other,oc,oa=self.reserve(sibling,94,1,contract=None,verified_stage_state=False)
            self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",10),(other.status,other.qty))
            permit=self.arm(other,sibling);self.assertIsNotNone(permit);f=FakeTransport()
            self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(permit,f,verified_fresh_quote=True))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,f,verified_fresh_quote=True))
            self.assertEqual([other.attempt_id],f.requests)
            with self.engine.connect() as db:
                j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id==other.attempt_id)).mappings().one()
            odno="0000000321";ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
                self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":odno}})
            bound=dict(identity=other.identity,symbol=sibling,attempt_id=other.attempt_id,client_key=oa["client_order_key"])
            self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(**bound,receipt=ack))
            for qty in (4,10):
                row=dict(pdno=sibling,sll_buy_dvsn_cd="01",ord_dvsn_cd="01",ord_qty="10",tot_ccld_qty=str(qty),tot_ccld_amt=str(qty*94),
                    avg_prvs="94",odno=odno,ord_dt=self.scope.trading_date.strftime("%Y%m%d"),ord_tmd=self.now.strftime("%H%M%S"),
                    market="J",rmn_qty=str(10-qty),cncl_cfrm_qty="0",rjct_qty="0")
                book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",True,True,
                    "fixture-native-page",1,(row,),raw_rows_digest((row,)))
                d=self.rt.receipts.receive_sell(**bound,broker_order_no=odno,book=book)
                self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d));self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
            self.check_independent_economics(other.attempt_id,10,"940",sibling)
            self.assertEqual(original,self.target_state(ident,attempt,target,eid));self.assert_pending(ident,attempt,target)
            marker(dict(market="KR",holdings=N,case=mode,boundary=status,target_fake=posts,stored="POSSIBLE_SEND",
                target_stage="TP1 reservation retained",fresh_target_qty=10,fresh_target_status=blocked.status,
                sibling_fake=1,sibling_qty=10,sibling_gross="940",duplicate=0,new_runtime_owner=2,target_exact_rows_unchanged=True,
                local_repair=no_send,balance_repair=balance,elapsed_ms=(time.perf_counter()-t)*1000))
        finally:self.wire_end();kr_fixture.KRFullProtectionScaling.cleanup_case(self)

class Baseline(unittest.TestCase):
    def test_native(self):
        for market,cls in (("US",US),("KR",KR)):
            for mode in MODES:
                with self.subTest(market=market,mode=mode,holdings=N):
                    t=cls();t.exercise(mode)
if __name__=="__main__":unittest.main()
