"""Same native BUY receipt lifecycle under 5/10/15 existing KR holdings; isolated only."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from statistics import mean,median
from time import perf_counter
from zoneinfo import ZoneInfo
from math import ceil
import os,unittest
import sqlalchemy as sa
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.kr_buy_cash_source import KRBuyCashSource,KRBuyFeeWitness,kr_buy_cash_source_digest
from trader.settlement.schema import metadata as settlement_metadata,applications,evidence
from test_kr_session_runtime import KRRuntimeBuy
from test_kr_session_gate import at,window

class KRBuyDrainCost(unittest.TestCase):
    setUp=KRRuntimeBuy.setUp
    tearDown=KRRuntimeBuy.tearDown
    count=KRRuntimeBuy.count
    make=KRRuntimeBuy.make
    make_ws=KRRuntimeBuy.make_ws
    ws_trade=KRRuntimeBuy.ws_trade
    setup_native_buy=KRRuntimeBuy.setup_native_buy

    def start(self,n):
        rt,self.ident,args,arm=self.setup_native_buy()
        settlement_metadata.drop_all(self.engine);settlement_metadata.create_all(self.engine)
        self._settlement_created=True
        self.symbols=tuple(f"{900000+i:06d}" for i in range(n))
        with self.engine.begin() as c:
            for s in self.symbols:
                c.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol=s,
                    snapshot_id="prior-native",holding=4,orderable=4,uncertain=False))
                c.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch=self.scope.epoch,
                    symbol=s,owner="PB1",lifecycle="held-"+s))
        self.work=replace(rt._workset,pb1_holdings=frozenset(self.symbols))
        self.rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,protection_window=window(self.scope,"protection_day"),
            entry_window=window(self.scope),workset=self.work,clock=lambda:self.now,writer_term=1)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.rt.reserve_verified_entry(self.claim,**args).status)
        p=self.rt.arm_buy(**arm);self.assertIsNotNone(p);self.transport=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_buy_fake(p,self.transport,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        with self.engine.connect() as c:
            j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="a")).mappings().one()
        self.bound=dict(identity=self.ident,symbol="005930",attempt_id="a",client_key="key-a")
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":"123"}})
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_buy_ack(**self.bound,receipt=ack))
        self.raw=dict(pdno="005930",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="02",
            ord_qty="2",tot_ccld_qty="1",tot_ccld_amt="24",avg_prvs="24",odno="0000000123",
            ord_tmd=self.now.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),market="J",ord_dvsn_cd="00",
            ord_unpr="25",rmn_qty="1",cncl_cfrm_qty="0",rjct_qty="0")

    def book(self,final=False,**changes):
        row=self.raw|({"tot_ccld_qty":"2","tot_ccld_amt":"49","rmn_qty":"0"} if final else {})|changes
        return NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,
            "kis_authenticated_order_book",True,True,"query",1,(row,),raw_rows_digest((row,)))

    def receive(self,b):
        return self.rt.receipts.receive_buy(**self.bound,broker_order_no="0000000123",book=b)

    def restart(self):
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        self.rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,protection_window=window(self.scope,"protection_day"),
            entry_window=None,workset=self.work,clock=lambda:self.now,writer_term=1)

    def state(self):
        tables=(self.g.actions,self.g.attempts,self.g.dispatch_journal,self.g.ack_bindings,self.g.receipts,
                self.g.custody,self.buy.reserved,self.buy.cash,self.buy.cash_refreshes,applications,evidence)
        with self.engine.connect() as c:
            return tuple(tuple(sorted((repr(dict(r)) for r in c.execute(sa.select(t)).mappings()))) for t in tables)

    def cash(self,book):
        with self.engine.connect() as c:
            cash=c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR",self.buy.cash.c.account==self.account)).mappings().one()
        broker=FinalBrokerSnapshot(self.scope,self.now,"b"*64,True,True,"KRW",Decimal(49),
            (FinalBrokerHolding("005930",2,2),)+tuple(FinalBrokerHolding(s,4,4) for s in self.symbols))
        source=KRBuyCashSource(broker,book,KRBuyFeeWitness(self.account,self.scope.epoch,"0000000123",self.scope.trading_date,Decimal(1),"f"*64,True))
        proof=TerminalBuyCashProof("cash","cash-new",cash["revision"],1,"0000000123","KRX","KRW",
            Decimal(49),Decimal(1),Decimal(49),kr_buy_cash_source_digest(source),True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.rt.refresh_buy_cash(**self.bound,proof=proof,source=source))
        self.assertEqual("CASH_REFRESH_ALREADY_APPLIED",self.rt.refresh_buy_cash(**self.bound,proof=proof,source=source))

    def measured(self,call):
        statements=[]
        def count(c,cur,stmt,params,ctx,many):statements.append(stmt)
        sa.event.listen(self.engine,"before_cursor_execute",count)
        try:
            t=perf_counter();call();ms=(perf_counter()-t)*1000
        finally:sa.event.remove(self.engine,"before_cursor_execute",count)
        return dict(ms=ms,sql=len(statements),writes=sum(s.lstrip().upper().startswith(("INSERT","UPDATE","DELETE")) for s in statements),
            locked=sum("FOR UPDATE" in s.upper() for s in statements),
            wrapper_receipt=sum("cc_v4_receipts" in s.lower() for s in statements),
            select_count=sum(s.lstrip().upper().startswith("SELECT") for s in statements))

    def sample(self,d):
        old=self.state()
        values=[self.measured(lambda:self.assertEqual("APPLIED",self.rt.receipts.drain_buy(d))) for _ in range(32)][2:]
        self.assertEqual(old,self.state())
        self.assertEqual(["a"],self.transport.requests)
        times=sorted(x["ms"] for x in values)
        return dict(mean=mean(times),p50=median(times),p95=times[ceil(.95*len(times))-1],max=times[-1],
            sql=sum(x["sql"] for x in values),writes=sum(x["writes"] for x in values),locked=sum(x["locked"] for x in values),
            select_count=sum(x["select_count"] for x in values),samples=len(values))

    def test_native_buy_pending_and_repeated_receipt_load(self):
        n=int(os.getenv("CC_V4_KR_BUY_DRAIN_LOAD","5"));self.assertIn(n,(5,10,15))
        self.start(n)
        p=self.receive(self.book())
        self.now=at(15,40);self.restart()
        page=self.rt.receipts.discover_pending();self.assertEqual((p,),tuple(x.digest for a in page.attempts for x in a.receipts))
        partial_apply=self.measured(lambda:self.assertEqual("APPLIED",self.rt.receipts.drain_buy(p)))
        partial_replay=self.sample(p)
        final=self.receive(self.book(True))
        full_apply=self.measured(lambda:self.assertEqual("APPLIED",self.rt.receipts.drain_buy(final)))
        full_before=self.sample(final)
        self.cash(self.book(True));self.restart()
        terminal_replay=self.sample(final)
        self.assertEqual(final,self.receive(replace(self.book(True),query_id="fresh-complete-original")))
        with self.engine.connect() as c:
            a=c.execute(sa.select(applications)).mappings().one()
            r=c.execute(sa.select(self.buy.reserved)).mappings().one()
            h=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.account==self.account)).mappings().all()
        self.assertEqual((a["applied_qty"],a["applied_notional"]),(2,Decimal(49)))
        self.assertEqual((r["filled_qty"],r["filled_cost_micros"],r["terminal"]),(2,49_000_000,True))
        self.assertEqual({x["symbol"]:x["holding"] for x in h if x["holding"]>0},{"005930":2}|dict.fromkeys(self.symbols,4))
        self.assertEqual(2,self.count(evidence));self.assertEqual(2,self.count(self.g.receipts))
        self.assertEqual(["a"],self.transport.requests)
        print("V4_KR_BUY_DRAIN_COST",dict(n=n,partial_apply=partial_apply,full_apply=full_apply,
            partial_replay=partial_replay,full_before=full_before,terminal_replay=terminal_replay,duplicate=0,orders=1))
