"""Same native BUY receipt lifecycle under 5/10/15 existing KR holdings; isolated only."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from statistics import mean,median
from time import perf_counter,thread_time
import gc
from zoneinfo import ZoneInfo
from math import ceil
import os,unittest
from unittest.mock import patch
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from trader.settlement.core import SettlementConflict
import sqlalchemy as sa
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook,native_kr_buy_observation,linked_native_buy_book_proof
from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.kr_buy_cash_source import KRBuyCashSource,KRBuyFeeWitness,kr_buy_cash_source_digest
from trader.settlement.schema import metadata as settlement_metadata,applications,evidence
from test_kr_session_runtime import KRRuntimeBuy
from test_kr_session_gate import at,window

class KRBuyDrainCost(unittest.TestCase):
    setUp=KRRuntimeBuy.setUp
    def tearDown(self):
        # Original fixture's initial inbox metadata predates the session's
        # additional tables. Drop only this fixture runtime's owned schema
        # objects before its existing teardown, never the public schema.
        try:
            if hasattr(self,"rt"):self.rt.metadata.drop_all(self.engine)
        finally:KRRuntimeBuy.tearDown(self)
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
                self.g.custody,self.buy.reserved,self.buy.cash,self.buy.cash_refreshes,self.rt.receipts.buy_outcomes,self.rt.receipts.events,applications,evidence)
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
        statements=[];boundaries=[];sql_ms={"wrapper":0.,"lower":0.};sql_start={}
        phase="wrapper";gc_start=[];gc_ms={"wrapper":0.,"lower":0.};parts={}
        lower=self.rt.receipts.buy.drain;proof=self.rt.receipts.buy._exact_closed_pb1_replay
        def bound(*a,**kw):
            nonlocal phase
            q=perf_counter();u=thread_time();boundaries.append(len(statements))
            parts["wrapper_ms"]=(q-t)*1000;parts["wrapper_cpu_ms"]=(u-cpu)*1000
            phase="lower"
            try:return lower(*a,**kw)
            finally:
                parts["lower_ms"]=(perf_counter()-q)*1000;parts["lower_cpu_ms"]=(thread_time()-u)*1000
        def exact(*a,**kw):
            q=perf_counter();u=thread_time()
            try:
                result=proof(*a,**kw);parts["exact_closed_result"]=result;return result
            finally:
                parts["exact_closed_ms"]=(perf_counter()-q)*1000
                parts["exact_closed_cpu_ms"]=(thread_time()-u)*1000
        def before(c,cur,stmt,params,ctx,many):
            statements.append(stmt);sql_start[id(ctx)]=(phase,perf_counter())
        def after(c,cur,stmt,params,ctx,many):
            lane,q=sql_start.pop(id(ctx));sql_ms[lane]+=(perf_counter()-q)*1000
        def on_gc(event,info):
            if event=="start":gc_start.append((phase,perf_counter()))
            elif gc_start:
                lane,q=gc_start.pop();gc_ms[lane]+=(perf_counter()-q)*1000
        sa.event.listen(self.engine,"before_cursor_execute",before)
        sa.event.listen(self.engine,"after_cursor_execute",after);gc.callbacks.append(on_gc)
        try:
            with patch.object(self.rt.receipts.buy,"drain",side_effect=bound),patch.object(self.rt.receipts.buy,"_exact_closed_pb1_replay",side_effect=exact):
                t=perf_counter();cpu=thread_time();call();ms=(perf_counter()-t)*1000
            self.assertEqual(1,len(boundaries));self.assertFalse(sql_start)
        finally:
            gc.callbacks.remove(on_gc)
            sa.event.remove(self.engine,"before_cursor_execute",before);sa.event.remove(self.engine,"after_cursor_execute",after)
        parts.update(wrapper_sql_ms=sql_ms["wrapper"],lower_sql_ms=sql_ms["lower"],
            wrapper_gc_ms=gc_ms["wrapper"],lower_gc_ms=gc_ms["lower"])
        return dict(ms=ms,sql=len(statements),writes=sum(s.lstrip().upper().startswith(("INSERT","UPDATE","DELETE")) for s in statements),
            locked=sum("FOR UPDATE" in s.upper() for s in statements),wrapper_sql=boundaries[0],
            select_count=sum(s.lstrip().upper().startswith("SELECT") for s in statements),parts=parts)

    def sample(self,d):
        old=self.state()
        values=[self.measured(lambda:self.assertEqual("APPLIED",self.rt.receipts.drain_buy(d))) for _ in range(32)][2:]
        self.assertEqual(old,self.state())
        self.assertEqual(["a"],self.transport.requests)
        times=sorted(x["ms"] for x in values)
        return dict(mean=mean(times),p50=median(times),p95=times[ceil(.95*len(times))-1],max=times[-1],
            sql=sum(x["sql"] for x in values),writes=sum(x["writes"] for x in values),locked=sum(x["locked"] for x in values),
            select_count=sum(x["select_count"] for x in values),wrapper_sql=sum(x["wrapper_sql"] for x in values),
            samples=len(values),samples_ms=times,phase_rows=[dict(ms=x["ms"],**x["parts"]) for x in values])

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

    def test_original_link_corruptions_and_live_pending_reread(self):
        self.start(int(os.getenv("CC_V4_KR_BUY_DRAIN_LOAD","5")))
        p=self.receive(self.book());before=self.state()
        o,r,j,e,f=self.rt.receipts.buy_outcomes,self.buy.reserved,self.g.dispatch_journal,self.rt.receipts.events,self.g.receipts
        with self.engine.connect() as c:
            event_id=c.execute(sa.select(o.c.identity).where(o.c.attempt_id=="a")).scalar_one()
        cases=((o,o.c.attempt_id=="a","native_kr_buy_digest","bad"),
               (o,o.c.attempt_id=="a","price_micros",26_000_000),
               (r,r.c.attempt_id=="a","native_kr_order_required",False),
               (j,j.c.attempt_id=="a","writer_term",2),
               (e,e.c.identity==event_id,"digest","bad"),
               (f,f.c.digest==p,"symbol","000660"))
        for table,where,key,bad in cases:
            with self.subTest(table=table.name,key=key):
                with self.engine.begin() as c:
                    value=c.execute(sa.select(table.c[key]).where(where)).scalar_one()
                    c.execute(table.update().where(where).values(**{key:bad}))
                try:
                    with self.assertRaises(SettlementConflict):
                        self.rt.receipts.drain_buy(p)
                    self.assertEqual(0,self.count(applications))
                    self.assertEqual(["a"],self.transport.requests)
                finally:
                    with self.engine.begin() as c:c.execute(table.update().where(where).values(**{key:value}))
                self.assertEqual(before,self.state())
        # Actual two separate connections at the original wrapper/lower boundary.
        # A raw native receipt retained proof changes after the wrapper has
        # read successfully. The lower fresh read must reject both arms.
        seen=Event();release=Event();lower=self.rt.receipts.buy.drain
        def wait(*a,**kw):
            seen.set();self.assertTrue(release.wait(10));return lower(*a,**kw)
        with patch.object(self.rt.receipts.buy,"drain",side_effect=wait):
            with ThreadPoolExecutor(max_workers=1) as pool:
                future=pool.submit(self.rt.receipts.drain_buy,p)
                try:
                    self.assertTrue(seen.wait(10))
                    with self.engine.begin() as c:
                        saved=c.execute(sa.select(f.c.native_kr_book_proof).where(f.c.digest==p)).scalar_one()
                        c.execute(f.update().where(f.c.digest==p).values(native_kr_book_proof=dict(saved,digest="corrupt")))
                finally:release.set()
                try:
                    with self.assertRaises(SettlementConflict):future.result(timeout=10)
                    self.assertEqual(0,self.count(applications))
                finally:
                    with self.engine.begin() as c:c.execute(f.update().where(f.c.digest==p).values(native_kr_book_proof=saved))
        self.assertEqual(before,self.state())
        if self.engine.dialect.name=="postgresql":
            # Hold the existing account writer in another real PG transaction;
            # fresh lower lock must fail with exact lock-unavailable, no DML.
            with self.engine.begin() as c:
                c.execute(sa.select(self.g.writer).where(self.g.writer.c.market=="KR",self.g.writer.c.account==self.account).with_for_update()).one()
                with ThreadPoolExecutor(max_workers=1) as pool:
                    future=pool.submit(self.rt.receipts.drain_buy,p,lock_timeout_ms=50)
                    with self.assertRaises(sa.exc.DBAPIError) as failure:future.result(timeout=10)
                    self.assertEqual("55P03",getattr(failure.exception.orig,"pgcode",None) or getattr(failure.exception.orig,"sqlstate",None))
            self.assertEqual(before,self.state())
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(p))
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(p))
        self.assertEqual(1,self.count(applications));self.assertEqual(1,self.count(evidence))
        self.assertEqual(["a"],self.transport.requests)
        print("V4_KR_BUY_DRAIN_FENCES",dict(tamper=6,lower_fresh_reject=True,real_pg_lock=self.engine.dialect.name=="postgresql",duplicate=0,orders=1))

    def test_exact_closed_query_fresh_bind_and_db_state(self):
        self.start(int(os.getenv("CC_V4_KR_BUY_DRAIN_LOAD","5")))
        p=self.receive(self.book());self.assertEqual("APPLIED",self.rt.receipts.drain_buy(p))
        full=self.book(True);d=self.receive(full);self.assertEqual("APPLIED",self.rt.receipts.drain_buy(d))
        self.now=at(15,40);self.cash(full);self.restart()
        obs=native_kr_buy_observation(**self.bound,broker_order_no="0000000123",requested_qty=2,book=full)
        incoming=linked_native_buy_book_proof(identity=self.ident,symbol="005930",obs=obs,book=full)
        f=self.g.receipts;g=self.g
        with self.engine.connect() as c:
            row=c.execute(sa.select(f).where(f.c.digest==d)).mappings().one()
        old=self.state();lower=self.rt.receipts.buy
        def fast(*,ident=self.ident,symbol="005930",attempt="a",observation=obs,digest=d,body=row["body"],proof=incoming):
            return lower._exact_closed_pb1_replay(ident,symbol,attempt,observation,body,digest,proof)
        self.assertTrue(fast())
        stmt=getattr(lower,"_closed_pb1_replay_query",None)
        changes=(
            dict(symbol="000660"),dict(attempt="other"),dict(digest="a"*64),
            dict(ident=replace(self.ident,account_id="c"*64),observation=replace(obs,account_scope="c"*64)),
            dict(ident=replace(self.ident,trading_epoch_id="other-epoch"),observation=replace(obs,trading_epoch_id="other-epoch")),
            dict(ident=replace(self.ident,lifecycle_id="other-cycle"),observation=replace(obs,position_cycle_id="other-cycle")),
            dict(ident=replace(self.ident,trade_date=self.ident.trade_date-timedelta(days=1)),
                 observation=replace(obs,broker_trade_date=obs.broker_trade_date-timedelta(days=1))),
            dict(observation=replace(obs,client_order_key="other-client")),
            dict(observation=replace(obs,broker_order_no="0000000124")),
            dict(observation=replace(obs,evidence_digest="b"*64)),
            dict(observation=replace(obs,cumulative_qty=3,requested_qty=3,cumulative_notional=Decimal(75),execution_price=Decimal(25))),
            dict(observation=replace(obs,cumulative_notional=Decimal(50),execution_price=Decimal(25))),
        )
        for kw in changes:
            with self.subTest(kw=kw.keys()):
                # Deliberately retain the original digest/body to catch stale
                # parameter/result reuse. None of these probes has authority.
                self.assertFalse(fast(**kw));self.assertTrue(fast())
                if stmt is not None:self.assertIs(stmt,lower._closed_pb1_replay_query)
        tables=((self.buy.reserved,self.buy.reserved.c.attempt_id=="a","terminal",False),
                (self.buy.cash_refreshes,self.buy.cash_refreshes.c.attempt_id=="a","proof_digest",""),
                (applications,applications.c.side=="BUY","applied_notional",Decimal(50)),
                (evidence,evidence.c.confirmed_cumulative_qty==2,"evidence_digest","wrong"),
                (g.ack_bindings,g.ack_bindings.c.attempt_id=="a","broker_order_no","0000000124"),
                (g.dispatch_journal,g.dispatch_journal.c.attempt_id=="a","writer_term",2))
        for table,where,key,bad in tables:
            with self.subTest(table=table.name,key=key):
                with self.engine.begin() as c:
                    saved=c.execute(sa.select(table.c[key]).where(where)).scalar_one()
                    c.execute(table.update().where(where).values(**{key:bad}))
                try:self.assertFalse(fast())
                finally:
                    with self.engine.begin() as c:c.execute(table.update().where(where).values(**{key:saved}))
                self.assertTrue(fast())
                if stmt is not None:self.assertIs(stmt,lower._closed_pb1_replay_query)
        with self.engine.begin() as c:
            c.execute(f.update().where(f.c.digest==d).values(native_kr_book_proof=dict(row["native_kr_book_proof"],digest="bad")))
        try:
            with self.assertRaises(SettlementConflict):fast()
        finally:
            with self.engine.begin() as c:c.execute(f.update().where(f.c.digest==d).values(native_kr_book_proof=row["native_kr_book_proof"]))
        self.assertTrue(fast());self.assertEqual(old,self.state())
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(d))
        self.assertEqual(["a"],self.transport.requests)
        print("V4_KR_BUY_LOWER_FRESH",dict(changed_bind=len(changes),changed_db=len(tables),corrupt_original=1,
             statement_reused=stmt is not None,duplicate=0,orders=1))
