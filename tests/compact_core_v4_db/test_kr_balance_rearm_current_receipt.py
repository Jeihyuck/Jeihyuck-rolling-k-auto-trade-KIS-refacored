"""Actual existing KR balance-denial hard-stop rearm, original ACK and raw receipt."""
from datetime import datetime,timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo
import os,unittest
import sqlalchemy as sa
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.settlement.core import SettlementConflict
from trader.settlement.schema import applications,evidence
from test_balance_denial_rearm import KRBalanceDenialRearm

class KRBalanceNativeCurrent(unittest.TestCase):
    setUp=KRBalanceDenialRearm.setUp
    tearDown=KRBalanceDenialRearm.tearDown
    connect=KRBalanceDenialRearm.connect
    restart=KRBalanceDenialRearm.restart
    count=KRBalanceDenialRearm.count
    position=KRBalanceDenialRearm.position
    contract=KRBalanceDenialRearm.contract
    claim=KRBalanceDenialRearm.claim
    reserve=KRBalanceDenialRearm.reserve
    refresh=KRBalanceDenialRearm.refresh
    retire=KRBalanceDenialRearm.retire
    rearm=KRBalanceDenialRearm.rearm

    def start(self):
        self.retire();out=self.rearm()
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        self.assertEqual(self.old.identity,out.identity);self.assertEqual(10,out.qty)
        self.restart()
        p=self.rt.arm_sell(identity=out.identity,symbol="005930",attempt_id="new",writer_term=1,
            custody_snapshot_id=self.fresh,verified_fresh_quote=True)
        self.assertIsNotNone(p);self.fake=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(p,self.fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(p,self.fake,verified_fresh_quote=True))
        self.assertEqual(["new"],self.fake.requests)
        self.ident=out.identity
        self.bound=dict(identity=self.ident,symbol="005930",attempt_id="new",client_key="client-new")
        with self.engine.connect() as c:
            j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="new")).mappings().one()
            prior=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="old")).mappings().one()
            p=c.execute(sa.select(self.g.local_no_send).where(self.g.local_no_send.c.attempt_id=="old")).mappings().one()
        self.assertEqual((prior["status"],p["reason"]),("PROVEN_NO_TRANSPORT_BALANCE","BALANCE_PRE_TRANSPORT_DENIED"))
        self.assertNotEqual(prior["snapshot_id"],j["snapshot_id"]);self.assertEqual("MARKET",j["kr_native_intent"]["order_type"])
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":"123"}})
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(**self.bound,receipt=ack))
        self.raw=dict(pdno="005930",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="01",
            ord_dvsn_cd="01",ord_qty="10",tot_ccld_qty="4",tot_ccld_amt="376",avg_prvs="94",odno="0000000123",
            ord_tmd=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"]).astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),
            market="J",rmn_qty="6",cncl_cfrm_qty="0",rjct_qty="0")
    def book(self,full=False):
        r=self.raw|({"tot_ccld_qty":"10","tot_ccld_amt":"940","rmn_qty":"0"} if full else {})
        return NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",True,True,
            "fixture-complete-native",1,(r,),raw_rows_digest((r,)))
    def receive(self,full=False):
        return self.rt.receipts.receive_sell(**self.bound,broker_order_no="0000000123",book=self.book(full))
    def state(self):
        tabs=(self.g.actions,self.g.attempts,self.g.reservations,self.g.local_no_send,self.g.dispatch_journal,
              self.g.ack_bindings,self.g.receipts,self.g.custody,self.buy.cash,applications,evidence)
        with self.engine.connect() as c:return tuple(tuple(sorted(repr(dict(r)) for r in c.execute(sa.select(t)).mappings())) for t in tabs)
    def check_replay(self,d,full,expected):
        before=self.state()
        if expected=="reject":
            with self.assertRaisesRegex(SettlementConflict,"KR_CURRENT_NATIVE_RECEIVE_CLAIM_UNPROVEN"):self.receive(full)
        else:self.assertEqual(d,self.receive(full))
        self.assertEqual(before,self.state())
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        self.assertEqual(before,self.state())
    def test_real_rearm_original_current_partial_and_full_after_restart(self):
        self.start();p=self.receive();self.assertEqual("APPLIED",self.rt.receipts.drain_sell(p))
        mode=os.getenv("CC_V4_KR_BALANCE_RECEIPT_EXPECT","accept")
        self.check_replay(p,False,mode)
        f=self.receive(True);self.assertEqual("APPLIED",self.rt.receipts.drain_sell(f))
        self.restart();self.check_replay(f,True,mode)
        # Historical lower watermark and explicit APPLIED drain must stay readable.
        self.check_replay(p,False,"accept")
        with self.engine.connect() as c:
            a=c.execute(sa.select(applications)).mappings().one()
            h=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="005930")).mappings().one()
        self.assertEqual((a["applied_qty"],a["applied_notional"],h["holding"]),(10,Decimal(940),0))
        self.assertEqual(2,self.count(evidence));self.assertEqual(["new"],self.fake.requests)
        print("V4_KR_BALANCE_REARM_CURRENT",dict(mode=mode,partial=4,full=10,gross=940,orders=1,duplicate=0,history=True))
