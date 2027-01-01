"""Current approved KR receipt full native-shaped book cost; isolated PostgreSQL only.
Source book history rows synthetic, not original retained KIS archive. Existing real
native wire, reservation/permit/fake+ACK and exact lower receipt/economics unchanged.
No product edits; instrumented call counts separate from plain wall.
"""
from dataclasses import replace
from datetime import datetime,timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo
from time import perf_counter_ns,thread_time_ns
from collections import Counter,defaultdict
from contextlib import ExitStack
from unittest.mock import patch
import json,os,sqlalchemy as sa
from test_native_final_send_profile import ActualProfile
from trader.compact_core_v4 import kr_receipt_runtime as rtmod,kr_sell_native_amount as smod,kr_buy_native_amount as bmod
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
from trader.settlement.core import SettlementConflict
from trader.settlement.schema import applications,evidence,metadata as settlement_metadata
from test_kr_session_runtime import KRRuntimeBuy
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from test_kr_session_gate import at,window

def past_rows(day,count):
    # Same broker day; distinct unrelated earlier native-shaped complete raw rows.
    # These are source-only synthetic rows, not imported economic records.
    return tuple(dict(pdno=str(300000+i%1000),sll_buy_dvsn_cd="02" if i%2 else "01",
        ord_dvsn_cd="00" if i%2 else "01",ord_unpr="100",ord_qty="3",tot_ccld_qty="3",
        tot_ccld_amt="300",avg_prvs="100",odno=f"{10000+i:010d}",ord_dt=day,
        ord_tmd="091000",market="J",rmn_qty="0",cncl_cfrm_qty="0",rjct_qty="0")
        for i in range(count))

class Trace:
    def __init__(self,engine,instrumented,nrows):
        self.engine=engine;self.on=instrumented;self.nrows=nrows;self.phase="none";self.arm=os.environ["KR_BOOK_ARM"]
        self.sql=defaultdict(Counter);self.elapsed=defaultdict(list);self.calls=defaultdict(Counter)
        self.hash_ms=defaultdict(list);self.capture_ms=defaultdict(list);self.st=ExitStack();self.book_ids=set()
    def sql_before(self,c,cur,stmt,params,ctx,many):
        self.sql[self.phase]["sql"]+=1
        self.sql[self.phase]["lock"]+=int("FOR UPDATE" in stmt.upper())
        self.sql[self.phase]["dml"]+=int(stmt.lstrip().upper().startswith(("INSERT","UPDATE","DELETE")))
    def __enter__(self):
        sa.event.listen(self.engine,"before_cursor_execute",self.sql_before)
        if self.on:
            for mod,name in ((rtmod,"_order_no"),(smod,"_order_no"),(bmod,"_order_no")):
                if not hasattr(mod,name):continue
                original=getattr(mod,name)
                def wrap(value,original=original,key=mod.__name__.split(".")[-1]):
                    self.calls[self.phase][key]+=1
                    return original(value)
                self.st.enter_context(patch.object(mod,name,wrap))
            for mod in (smod,bmod):
                original=mod.raw_rows_digest
                def wrap(rows,original=original,key=mod.__name__.split(".")[-1]):
                    full=id(rows) in self.book_ids and isinstance(rows,tuple) and len(rows)==self.nrows
                    t=perf_counter_ns();cpu=thread_time_ns()
                    try:return original(rows)
                    finally:
                        if full:
                            self.calls[self.phase][key+"_full_hash"]+=1
                            self.hash_ms[self.phase].append(((perf_counter_ns()-t)/1e6,(thread_time_ns()-cpu)/1e6))
                self.st.enter_context(patch.object(mod,"raw_rows_digest",wrap))
            if self.arm=="candidate":
                for mod in (rtmod,bmod,smod):
                    original=getattr(mod,"_capture_native_book")
                    def capture(book,expected_type,broker_order_no,original=original,key=mod.__name__.split(".")[-1]):
                        full=id(book.rows) in self.book_ids
                        t=perf_counter_ns();cpu=thread_time_ns()
                        try:return original(book,expected_type,broker_order_no)
                        finally:
                            if full:
                                self.calls[self.phase][key+"_full_capture"]+=1
                                self.capture_ms[self.phase].append(((perf_counter_ns()-t)/1e6,(thread_time_ns()-cpu)/1e6))
                    self.st.enter_context(patch.object(mod,"_capture_native_book",capture))
        return self
    def __exit__(self,*a):
        self.st.close();sa.event.remove(self.engine,"before_cursor_execute",self.sql_before)
    def run(self,phase,fn,*a,**kw):
        self.phase=phase;start=perf_counter_ns();cpu=thread_time_ns()
        try:return fn(*a,**kw)
        finally:
            self.elapsed[phase].append(((perf_counter_ns()-start)/1e6,(thread_time_ns()-cpu)/1e6))
            self.phase="none"
    def report(self):
        return dict(sql={p:dict(v) for p,v in self.sql.items()},elapsed=dict(self.elapsed),
            calls={p:dict(v) for p,v in self.calls.items()},full_hash_ms=dict(self.hash_ms),full_capture_ms=dict(self.capture_ms))

class SellBook(ActualProfile):
    def test_raw_shared_book(self):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"]);extra=int(os.environ["KR_BOOK_NOISE"]);slot=int(os.environ["KR_BOOK_SLOT"])
        self.setup_case(n)
        try:self.exercise_book(n,extra,slot)
        finally:self.wire_end();self.cleanup_case()
    def exercise_book(self,n,extra,slot):
        assert self.engine.dialect.name=="postgresql"
        instrumented=slot==6
        self.refresh();self.wire_start(self.rt,[NativeSubscription(s) for s in self.symbols])
        trace=Trace(self.engine,instrumented,n+extra);fake=FakeTransport();links=[];day=self.scope.trading_date.strftime("%Y%m%d")
        history=past_rows(day,extra)
        with trace:
            start=perf_counter_ns()
            for i,symbol in enumerate(self.symbols,1):
                claim=trace.run("quote",self.claim_native,symbol,i)
                link=trace.run("reserve",self.reserve,claim)
                permit=trace.run("arm",self.arm,link)
                assert trace.run("dispatch",self.rt.dispatch_sell_fake,permit,fake,verified_fresh_quote=True)=="FAKE_ACK_OBSERVED"
                assert self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT"
                ident,attempt,client,symbol=link;broker=f"{200+i:010d}"
                with self.engine.connect() as c:j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id==attempt)).mappings().one()
                ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
                    self.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":broker}})
                assert trace.run("ack",self.rt.receipts.bind_sell_ack,identity=ident,symbol=symbol,attempt_id=attempt,client_key=client,receipt=ack)=="ACK_BOUND_NO_DISPATCH"
                stamp=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"]).astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S")
                assert all(r["ord_tmd"]<stamp for r in history)
                links.append((dict(identity=ident,symbol=symbol,attempt_id=attempt,client_key=client,broker_order_no=broker),stamp))
            def native_row(link,stamp,qty):
                return dict(pdno=link["symbol"],sll_buy_dvsn_cd="01",ord_dvsn_cd="01",ord_qty="10",
                    tot_ccld_qty=str(qty),tot_ccld_amt=str(qty*94),avg_prvs="94",odno=link["broker_order_no"],
                    ord_dt=day,ord_tmd=stamp,market="J",rmn_qty=str(10-qty),cncl_cfrm_qty="0",rjct_qty="0")
            def book(rows,tag):
                return NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",True,True,
                    tag,max(1,(len(rows)+99)//100),rows,raw_rows_digest(rows))
            # Shared complete fixture source, preceding older distinct same-day rows.
            books={q:book(history+tuple(native_row(k,stamp,q) for k,stamp in links),"fixture-book-"+str(q)) for q in (4,10)}
            assert len(fake.requests)==len(set(fake.requests))==n
            assert len(books[4].rows)==len(books[10].rows)==n+extra
            trace.book_ids={id(x.rows) for x in books.values()}
            first=links[0][0];raw=books[4].rows[-n]
            # original whole-book guard and row uniqueness, keep all existing state unchanged.
            faults=()
            if instrumented:
                faults=(replace(books[4],rows_sha256="0"*64),
                        book(books[4].rows+(dict(raw,odno=str(int(raw["odno"]))),),"duplicate"),
                        book(books[4].rows+(dict(raw,odno="bad"),),"malformed"),
                        replace(books[4],complete=False),replace(books[4],account_scope="foreign"),
                        book(tuple(dict(x,tot_ccld_amt="0") if x is raw else x for x in books[4].rows),"economic"))
                for b in faults:
                    with self.assertRaises(SettlementConflict):self.rt.receipts.receive_sell(**first,book=b)
            with self.engine.connect() as c:
                assert c.execute(sa.select(sa.func.count()).select_from(self.g.receipts)).scalar_one()==0
                assert c.execute(sa.select(sa.func.count()).select_from(applications)).scalar_one()==0
                assert all(x==(10,10) for x in c.execute(sa.select(self.g.custody.c.holding,self.g.custody.c.orderable).where(self.g.custody.c.market=="KR",self.g.custody.c.account==self.account,self.g.custody.c.symbol.in_(self.symbols))).all())
            # Timed receipt cohort includes every actual per-order fresh full book proof.
            # Fault controls above intentionally outside named receipt cohort.
            receipt_start=perf_counter_ns();digests={}
            for qty,label in ((4,"partial"),(10,"full")):
                for k,_ in links:
                    d=trace.run(label+"_receive",self.rt.receipts.receive_sell,**k,book=books[qty])
                    digests[(k["attempt_id"],qty)]=d
                    assert trace.run(label+"_apply",self.rt.receipts.drain_sell,d)=="APPLIED"
                    assert trace.run(label+"_repeat_receive",self.rt.receipts.receive_sell,**k,book=books[qty])==d
                    assert trace.run(label+"_repeat_drain",self.rt.receipts.drain_sell,d)=="APPLIED"
            for k,_ in links:
                d=trace.run("late_partial_receive",self.rt.receipts.receive_sell,**k,book=books[4])
                assert d==digests[(k["attempt_id"],4)] and trace.run("late_partial_drain",self.rt.receipts.drain_sell,d)=="APPLIED"
            receipt_ms=(perf_counter_ns()-receipt_start)/1e6;whole_ms=(perf_counter_ns()-start)/1e6
        with self.engine.connect() as c:
            assert c.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional,applications.c.priced_qty)).all()==[(10,Decimal(940),10)]*n
            assert c.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one()==2*n
            assert c.execute(sa.select(sa.func.count()).select_from(self.g.receipts).where(self.g.receipts.c.state=="APPLIED")).scalar_one()==2*n
            saved=c.execute(sa.select(self.g.receipts.c.digest,self.g.receipts.c.native_kr_book_proof)).all()
            for d,p in saved:
                q=next(q for (a,q),dd in digests.items() if dd==d)
                assert p["data"]["book_rows_sha256"]==books[q].rows_sha256
                assert p["digest"]==raw_rows_digest(p["data"])
            assert c.execute(sa.select(self.g.reservations.c.requested,self.g.reservations.c.filled,self.g.reservations.c.terminal)).all()==[(10,10,True)]*n
            assert c.execute(sa.select(self.g.custody.c.holding,self.g.custody.c.orderable).where(self.g.custody.c.market=="KR",self.g.custody.c.account==self.account,self.g.custody.c.symbol.in_(self.symbols))).all()==[(0,0)]*n
            cash=c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR",self.buy.cash.c.account==self.account)).mappings().one()
            assert cash["uncertain"] is True
        assert all(raw_rows_digest(b.rows)==b.rows_sha256 for b in books.values())
        if instrumented:
            for category in ("partial_receive","partial_repeat_receive","full_receive","full_repeat_receive","late_partial_receive"):
                cc=trace.calls[category]
                if trace.arm=="old":
                    assert cc["kr_receipt_runtime"]==n*(n+extra)
                    assert cc["kr_sell_native_amount"]>=n*(n+extra+1) and cc["kr_sell_native_amount_full_hash"]==n
                else:
                    assert cc["kr_sell_native_amount"]==n*(n+extra+2)
                    assert cc["kr_receipt_runtime_full_capture"]==n and cc["kr_sell_native_amount_full_hash"]==0
        print("KR_SHARED_BOOK_FIXED "+json.dumps(dict(arm=trace.arm,n=n,extra=extra,slot=slot,instrumented=instrumented,
            rows=n+extra,whole_ms=whole_ms,receipt_ms=receipt_ms,trace=trace.report(),fake=n,duplicate=0,qty=10*n,
            gross=940*n,evidence=2*n,receipts=2*n,cash_uncertain=True,source_fixture=True,faults=len(faults) if instrumented else 0)),flush=True)

class BuyBook(KRRuntimeBuy):
    def test_raw_buy_book(self):
        extra=int(os.environ["KR_BOOK_NOISE"]);slot=int(os.environ["KR_BOOK_SLOT"]);instrumented=slot==6
        rt,ident,args,arm=self.setup_native_buy()
        settlement_metadata.drop_all(self.engine);settlement_metadata.create_all(self.engine)
        self._settlement_created=True
        trace=Trace(self.engine,instrumented,extra+1)
        day=self.scope.trading_date.strftime("%Y%m%d");history=past_rows(day,extra)
        with trace:
            start=perf_counter_ns()
            assert trace.run("reserve",rt.reserve_verified_entry,self.claim,**args).status=="LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED"
            p=trace.run("arm",rt.arm_buy,**arm);assert p is not None
            fake=FakeTransport()
            checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
            assert trace.run("dispatch",rt.dispatch_buy_fake,p,fake,**checks)=="FAKE_ACK_OBSERVED"
            assert rt.dispatch_buy_fake(p,fake,**checks)=="PERMIT_INVALID_OR_SPENT" and fake.requests==["a"]
            with self.engine.connect() as c:j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="a")).mappings().one()
            bound=dict(identity=ident,symbol="005930",attempt_id="a",client_key="key-a")
            receipt=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
                self.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":"123"}})
            assert trace.run("ack",rt.receipts.bind_buy_ack,**bound,receipt=receipt)=="BUY_ACK_BOUND_NO_DISPATCH"
            row=dict(pdno="005930",ord_dt=day,sll_buy_dvsn_cd="02",ord_qty="2",
                 tot_ccld_qty="1",tot_ccld_amt="24",avg_prvs="24",odno="0000000123",
                 ord_tmd=self.now.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),
                 market="J",ord_dvsn_cd="00",ord_unpr="25",rmn_qty="1",cncl_cfrm_qty="0",rjct_qty="0")
            assert all(r["ord_tmd"]<row["ord_tmd"] for r in history)
            def book(r,tag):
                rows=history+(r,)
                return NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,
                    "kis_authenticated_order_book",True,True,tag,max(1,(len(rows)+99)//100),rows,raw_rows_digest(rows))
            partial=book(row,"partial")
            final=book(row|{"tot_ccld_qty":"2","tot_ccld_amt":"49","rmn_qty":"0"},"final")
            trace.book_ids={id(partial.rows),id(final.rows)}
            receive=lambda b:rt.receipts.receive_buy(**bound,broker_order_no="0000000123",book=b)
            faults=()
            if instrumented:
                duplicate_rows=partial.rows+(dict(row,odno="123"),)
                corrupt_rows=partial.rows+(dict(row,odno="bad"),)
                faults=(replace(partial,rows_sha256="0"*64),replace(partial,rows=duplicate_rows,rows_sha256=raw_rows_digest(duplicate_rows)),
                        replace(partial,rows=corrupt_rows,rows_sha256=raw_rows_digest(corrupt_rows)),
                        replace(partial,complete=False),replace(partial,account_scope="other"),book(row|{"ord_unpr":"26"},"wrong-price"))
                for b in faults:
                    with self.assertRaises(SettlementConflict):receive(b)
            assert self.count(self.g.receipts)==self.count(applications)==0
            receipt_start=perf_counter_ns()
            d=trace.run("partial_receive",receive,partial)
            assert trace.run("partial_apply",rt.receipts.drain_buy,d)=="APPLIED"
            assert trace.run("partial_repeat_receive",receive,partial)==d
            assert trace.run("partial_repeat_drain",rt.receipts.drain_buy,d)=="APPLIED"
            self.now=at(15,40);self.engine.dispose()
            self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
            rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,protection_window=window(self.scope,"protection_day"),
                entry_window=None,workset=rt._workset,clock=lambda:self.now,writer_term=1)
            f=trace.run("full_receive",receive,final)
            assert trace.run("full_apply",rt.receipts.drain_buy,f)=="APPLIED"
            assert trace.run("full_repeat_receive",receive,final)==f
            assert trace.run("full_repeat_drain",rt.receipts.drain_buy,f)=="APPLIED"
            assert trace.run("late_partial_receive",receive,partial)==d
            assert trace.run("late_partial_drain",rt.receipts.drain_buy,d)=="APPLIED"
            receipt_ms=(perf_counter_ns()-receipt_start)/1e6;whole_ms=(perf_counter_ns()-start)/1e6
        with self.engine.connect() as c:
            a=c.execute(sa.select(applications)).mappings().one()
            r=c.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="a")).mappings().one()
            h=c.execute(sa.select(self.g.custody).where(self.g.custody.c.symbol=="005930")).mappings().one()
            cash=c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR",self.buy.cash.c.account==self.account)).mappings().one()
            prf=dict(c.execute(sa.select(self.g.receipts.c.digest,self.g.receipts.c.native_kr_book_proof)).all())
        assert (a["applied_qty"],a["applied_notional"],a["priced_qty"])==(2,Decimal(49),2)
        assert (r["filled_qty"],r["filled_cost_micros"],r["terminal"])==(2,49_000_000,False)
        assert (h["holding"],h["uncertain"])==(2,True) and cash["uncertain"] is True
        assert self.count(evidence)==2 and self.count(self.g.receipts)==2
        assert prf[d]["data"]["book_rows_sha256"]==partial.rows_sha256 and prf[f]["data"]["book_rows_sha256"]==final.rows_sha256
        if instrumented:
            for category in ("partial_receive","partial_repeat_receive","full_receive","full_repeat_receive","late_partial_receive"):
                cc=trace.calls[category]
                if trace.arm=="old":
                    assert cc["kr_buy_native_amount"]>=2*(extra+1)+1 and cc["kr_buy_native_amount_full_hash"]==1
                else:
                    assert cc["kr_buy_native_amount_full_capture"]==1 and cc["kr_buy_native_amount_full_hash"]==0
        cash_start=perf_counter_ns()
        # Original exact cash refresh; extra rows must not create or infer another economic order.
        from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
        from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
        from trader.compact_core_v4.kr_buy_cash_source import KRBuyCashSource,KRBuyFeeWitness,kr_buy_cash_source_digest
        broker=FinalBrokerSnapshot(self.scope,self.now,"b"*64,True,True,"KRW",Decimal(49),(FinalBrokerHolding("005930",2,2),))
        source=KRBuyCashSource(broker,final,KRBuyFeeWitness(self.account,self.scope.epoch,"0000000123",self.scope.trading_date,Decimal(1),"f"*64,True))
        proof=TerminalBuyCashProof("cash","cash-new",cash["revision"],1,"0000000123","KRX","KRW",
            Decimal(49),Decimal(1),Decimal(49),kr_buy_cash_source_digest(source),True,True)
        assert rt.refresh_buy_cash(**bound,proof=proof,source=source)=="CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY"
        assert rt.refresh_buy_cash(**bound,proof=proof,source=source)=="CASH_REFRESH_ALREADY_APPLIED"
        with self.engine.connect() as c:
            r=c.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="a")).mappings().one()
            cash=c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR",self.buy.cash.c.account==self.account)).mappings().one()
            assert r["terminal"] and cash["spendable_micros"]==49_000_000 and cash["uncertain"] is False
        assert rt.refresh_custody(symbol="005930",expected_revision=h["revision"],previous_snapshot_id=h["snapshot_id"],new_snapshot_id="fresh",
            broker_holding=2,broker_orderable=2,verified_fresh_custody=True)=="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY"
        print("KR_SHARED_BUY_BOOK_FIXED "+json.dumps(dict(arm=trace.arm,extra=extra,rows=extra+1,slot=slot,instrumented=instrumented,
            receipt_ms=receipt_ms,whole_ms=whole_ms,cash_and_custody_ms=(perf_counter_ns()-cash_start)/1e6,full_ms=(perf_counter_ns()-start)/1e6,trace=trace.report(),fake=1,duplicate=0,qty=2,gross=49,
            evidence=2,receipts=2,cash_refreshed=True,custody_refreshed=True,restart=True,source_fixture=True,faults=len(faults))),flush=True)
