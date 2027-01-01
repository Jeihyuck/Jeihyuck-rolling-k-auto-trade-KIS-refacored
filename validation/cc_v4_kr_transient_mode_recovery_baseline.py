"""#793 original process mode restore vs explicit current isolated KR balance gate.
No operator launcher parity claimed; fake native-shaped source only.
"""
import os,sys,json,unittest
from datetime import timedelta
from dataclasses import replace
from decimal import Decimal
import sqlalchemy as sa
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0" and os.environ["DRY_RUN"]=="1"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("NO_EXTERNAL_IO")
sys.addaudithook(guard)
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.decision_payload import event_identity
from trader.settlement.schema import applications,evidence
from test_balance_poll import KRAccountBalanceRefresh,witness,CustodyRow
from test_kr_session_gate import at

class Scenario(KRAccountBalanceRefresh):
    def exercise(self,case,owner):
        self.now=at(12,54) if owner=="am" else at(13,20)
        runtime_owner="am" if owner=="am" else "afternoon"
        self.restart(runtime_owner)
        calls=[];mode=os.environ.get("NONTRADING_EVAL_MODE")
        def source(scope):
            calls.append("fresh")
            return witness(scope,self.account,self.now,(CustodyRow("005930",10,10),CustodyRow("086280",10,10),CustodyRow("122630",66,66)))
        def poll_state():
            with self.engine.connect() as c:return dict(c.execute(sa.select(self.g.balance_poll_state).filter_by(market="KR",account=self.account)).mappings().one())
        first=self.rt.refresh_pb1_balance_source(read_balance=source)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",first.source_status)
        initial=dict(first.snapshots);oldtoken=poll_state()["verified_token"];self.assertTrue(oldtoken)
        # Actual exact unresolved TP on separate ordinary symbol. Never
        # clear it as a side effect of recovering current account evidence.
        tp=self.reserve(self.claim("005930",108),"pending-tp",custody_snapshot_id=initial["005930"])
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",2),(tp.status,tp.qty))
        f=FakeTransport("lost_ack")
        p=self.rt.arm_sell(identity=tp.identity,symbol="005930",attempt_id="pending-tp",
            writer_term=1,custody_snapshot_id=initial["005930"],verified_fresh_quote=True)
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(p,f,verified_fresh_quote=True))
        self.restart(runtime_owner)
        def pending():
            with self.engine.connect() as db:
                rows=[]
                for table in (self.g.attempts,self.g.reservations,self.g.dispatch_journal,self.g.ack_bindings,self.g.receipts,self.rt._sell.outcomes):
                    rows.append((table.name,tuple(sorted(repr(dict(x)) for x in db.execute(sa.select(table).where(table.c.attempt_id=="pending-tp")).mappings()))))
                rows.append(("action",tuple(sorted(repr(dict(x)) for x in db.execute(sa.select(self.g.actions).filter_by(action_key=tp.identity.action_key)).mappings()))))
                return tuple(rows)
        frozen=pending();before=self.rows()
        def failed(scope):
            calls.append(case)
            if case=="timeout":raise TimeoutError("synthetic native source failure")
            if case=="none":return None
            if case=="foreign":return witness(scope,"foreign",self.now,(CustodyRow("005930",10,10),CustodyRow("086280",10,10)))
            if case=="partial":
                return replace(witness(scope,self.account,self.now,(CustodyRow("005930",10,10),)),complete=False)
            raise AssertionError(case)
        self.now+=timedelta(seconds=1)
        lost=self.rt.refresh_pb1_balance_source(read_balance=failed)
        self.assertEqual(("BALANCE_SOURCE_UNVERIFIED",(),(),5.0),(lost.source_status,lost.outcomes,lost.snapshots,lost.retry_after_seconds))
        st=poll_state();self.assertIsNone(st["verified_token"]);self.assertIsNone(st["verified_source_digest"])
        self.assertEqual(1,st["failures"]);self.assertEqual(before,self.rows())
        # Prior account-derived snapshot is invalid despite fresh native
        # quote and caller True. No economic claim/reservation created.
        blocked=self.claim("086280",94)
        out=self.reserve(blocked,"denied",custody_snapshot_id=initial["086280"],verified_fresh_custody=True)
        self.assertEqual(("CUSTODY_UNPROVEN",None,0),(out.status,out.identity,out.qty))
        ev=event_identity(blocked.item)
        self.restart(runtime_owner)
        with self.engine.connect() as c:
            row=c.execute(sa.select(self.rt._inbox.events).filter_by(identity=ev)).mappings().one()
            self.assertEqual(("NO_ORDER","CUSTODY_UNPROVEN"),(row["state"],row["no_order_reason"]))
        self.assertEqual(1,self.count(self.g.reservations));self.assertEqual(frozen,pending());self.assertEqual(before,self.rows())
        for seconds in (0,1,2,3,4):
            if seconds:self.now+=timedelta(seconds=1)
            d=self.rt.refresh_pb1_balance_source(read_balance=lambda s:self.fail("retry deferral called source"))
            self.assertEqual("BALANCE_RETRY_DEFERRED",d.source_status)
            self.assertEqual(before,self.rows())
        self.now+=timedelta(seconds=1)
        ready=self.rt.refresh_pb1_balance_source(read_balance=source)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",ready.source_status)
        self.assertEqual((("005930","BALANCE_ACTIVE_ATTEMPT"),("086280","CUSTODY_REFRESHED_NO_ORDER_AUTHORITY")),ready.outcomes)
        st=poll_state();self.assertEqual(0,st["failures"]);self.assertNotEqual(oldtoken,st["verified_token"]);self.assertTrue(st["verified_token"])
        snap=dict(ready.snapshots)["086280"];self.assertNotEqual(initial["086280"],snap)
        self.assertEqual(before["005930"],self.rows()["005930"]);self.assertEqual(before["122630"],self.rows()["122630"])
        self.assertEqual(frozen,pending());self.assertEqual(["fresh",case,"fresh"],calls)
        self.restart(runtime_owner)
        now=self.now
        stop=self.reserve(self.claim("086280",94,2),"fresh-stop",contract=None,verified_stage_state=False,custody_snapshot_id=snap)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",10),(stop.status,stop.qty))
        arm=self.rt.arm_sell(identity=stop.identity,symbol="086280",attempt_id="fresh-stop",writer_term=1,
            custody_snapshot_id=snap,verified_fresh_quote=True)
        h=FakeTransport();self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(arm,h,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(arm,h,verified_fresh_quote=True))
        with self.engine.connect() as db:j=db.execute(sa.select(self.g.dispatch_journal).filter_by(attempt_id="fresh-stop")).mappings().one()
        receipt=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":"521"}})
        args=dict(identity=stop.identity,symbol="086280",attempt_id="fresh-stop",client_key="client-fresh-stop")
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(**args,receipt=receipt))
        row=dict(pdno="086280",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="01",
            ord_dvsn_cd="01",ord_qty="10",tot_ccld_qty="4",tot_ccld_amt="376",avg_prvs="94",
            odno="0000000521",ord_tmd=now.strftime("%H%M%S"),market="J",rmn_qty="6",cncl_cfrm_qty="0",rjct_qty="0")
        for raw in (row,row|dict(tot_ccld_qty="10",tot_ccld_amt="940",rmn_qty="0")):
            book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
                True,True,"fixture793",1,(raw,),raw_rows_digest((raw,)))
            d=self.rt.receipts.receive_sell(**args,broker_order_no="0000000521",book=book)
            self.restart(runtime_owner);self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        with self.engine.connect() as db:
            a=db.execute(sa.select(applications)).mappings().one()
            self.assertEqual((10,Decimal(940)),(a["applied_qty"],a["applied_notional"]))
            self.assertEqual(2,self.count(evidence))
        self.assertEqual((0,0),(self.rows()["086280"]["holding"],self.rows()["086280"]["orderable"]))
        self.assertEqual(frozen,pending());self.assertEqual(["pending-tp"],f.requests);self.assertEqual(["fresh-stop"],h.requests)
        self.assertEqual(mode,os.environ.get("NONTRADING_EVAL_MODE"))
        print("KR793_V4_BASELINE "+json.dumps(dict(backend=self.engine.dialect.name,owner=owner,runtime_owner=runtime_owner,case=case,
            initial_source="VERIFIED",failure=lost.source_status,old_source_invalidated=True,deferred_calls=0,source_calls=len(calls),
            stale_denial=out.status,fresh=ready.source_status,pending_unchanged=True,healthy_qty=10,healthy_gross="940",
            target_fake=1,sibling_fake=1,duplicate=0,actual_orders=0,network=0,explicit_gate_only=True),sort_keys=True),flush=True)

class Baseline(unittest.TestCase):
    def test_transient_failure(self):
        for owner in ("am","pm"):
            for case in ("timeout","none","foreign","partial"):
                with self.subTest(owner=owner,case=case):
                    t=Scenario();t.setUp()
                    try:t.exercise(case,owner)
                    finally:t.tearDown();t.doCleanups()
if __name__=="__main__":unittest.main()
