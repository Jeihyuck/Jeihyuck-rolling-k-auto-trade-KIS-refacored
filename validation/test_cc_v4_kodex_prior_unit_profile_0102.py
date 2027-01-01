"""Approved d232 KODEX next native unit predecessor proof amplification.
Original exact unit6/7 source path with 5/10/15 held PB1, eight current native
bar/quote policy advisories and independent actual native PB1 protective SELL.
No product, no real broker transport or authorization. PG only, isolated.
"""
import os,json,time,threading,statistics
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Scope,DecisionWorkset,Lane
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.completed_bars import IncrementalBarWindow
from trader.compact_core_v4.decision_inputs import bind_completed_bar
from trader.compact_core_v4.kr_ws_volume import native_volume_proof
from trader.compact_core_v4.kr_entry_advisory import evaluate_kr_entry_advisory
from trader.compact_core_v4 import kr_infinite_unit_state as units
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.kr_infinite_protection import KRInfiniteCycleWitness,cycle_witness_digest
from trader.compact_core_v4.kr_infinite_add import KRInfiniteCashWitness,cash_witness_digest
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.kr.infinite.models import BrokerPosition
from trader.execution_state import SemanticActionIdentity
from tests.compact_core_v4.test_native_ws_ingress import kr_trade
from tests.compact_core_v4.test_kr_ws_volume import DailyFixture
from test_native_quote_runtime_bridge import BridgeFixture
from test_kr_infinite_add import KRInfiniteAdd
from test_kr_session_gate import at
import test_kr_session_runtime as kr

class KRUnitProfile(BridgeFixture,KRInfiniteAdd):
    def setUp(self):
        super().setUp()
        self.n=int(os.environ["KODEX_LOAD"]);self.overlap=os.environ["KODEX_MODE"]=="overlap"
        self.held=("005930","086280")+tuple(str(200000+i).zfill(6) for i in range(self.n-2))
        self.entries=("000660",)+tuple(str(300000+i).zfill(6) for i in range(7))
        self.life={"005930":"c1","086280":"c2"}|{s:"cycle-"+s for s in self.held[2:]}
        self.work=DecisionWorkset(self.scope,frozenset(self.held),frozenset({"122630"}),
            frozenset(self.entries),frozenset(self.entries))
        self.rt=self.connect()
        # Original fixture already initialized the two-member lane. Extend
        # only this empty isolated seed, before any event or writer operation.
        # Original ENTRY capacity4 is sufficient for first-day no entry;
        # new day independently initializes eight current candidate slots.
        with self.engine.begin() as db:
            lane=self.rt._inbox.key(self.scope,Lane.PB1_PROTECTION)
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(self.rt._inbox.events)).scalar_one())
            self.assertEqual(1,db.execute(self.rt._inbox.lanes.update().where(self.rt._inbox.lanes.c.key==lane).values(capacity=4*self.n)).rowcount)
            db.execute(self.rt._inbox.symbols.insert(),[dict(lane_key=lane,symbol=s) for s in self.held[2:]])
            for s in self.held[2:]:
                db.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol=s,snapshot_id="snap",holding=10,orderable=10,uncertain=False))
                db.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch=self.scope.epoch,owner="PB1",lifecycle=self.life[s],symbol=s))
            for s in self.entries[1:]:
                db.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol=s,snapshot_id="snap",holding=0,orderable=0,uncertain=False))
                db.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch=self.scope.epoch,owner="PB1",lifecycle="new-"+s,symbol=s))
        self.hp=self.holdings(66);self.tls=threading.local();self.rows=[];self.roots=[]
        self.writer_held=threading.Event();self.release=threading.Event();self.sibling_writer=threading.Event()
        self.pids={};self.edge=False;self.controlled=None
    def tearDown(self):
        self.wire_end();super().tearDown()
    def holdings(self,q):
        return verify_holdings(scope=self.scope,broker_rows=(BrokerHolding(self.scope,"122630",q,q),)+
            tuple(BrokerHolding(self.scope,s,10,10) for s in self.held),
            ledger_rows=(OwnershipWitness(self.scope,"122630","KR_INFINITE","c3",q),)+
            tuple(OwnershipWitness(self.scope,s,"PB1",self.life[s],10) for s in self.held),
            broker_snapshot_complete=True,ledger_scope_verified=True)
    def position(self,s):
        p=kr.KRRuntimeProtection.position(self,"005930");life=self.life[s]
        return p|dict(code=s,position_cycle_id=life,position_lifecycle_id="native-life-"+life)
    def contract(self,s):return kr.KRRuntimeProtection.contract(self,s)
    def packet(self,s,last,bid,ask,vwap):
        f=kr_trade(s).split("^")
        f[1]=self.now.strftime("%H%M%S");f[2]=str(last);f[6]=str(vwap);f[10]=str(ask);f[11]=str(bid)
        f[33]=self.scope.trading_date.strftime("%Y%m%d")
        return "0|H0STCNT0|1|"+"^".join(f)
    def wire_claim(self,s,mark,lane):
        self.assertEqual(1,self.receive(self.packet(s,mark,mark,mark+1,mark)).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one(s))
        c=self.bridge.claim_protection(lane,term=1)
        self.assertEqual(("CLAIMED",s),(c.status,c.claim.item.event.symbol));return c.claim
    def quote_claim(self,price,seq):
        if not hasattr(self,"bridge"):return super().quote_claim(price,seq)
        return self.wire_claim("122630",price,Lane.INFINITE_PROTECTION)
    def current_day(self):
        self.hp=self.holdings(80)
        self.rt._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        self.rt._inbox.initialize(self.scope,Lane.ENTRY,capacity=8,term=1)
        self.wire_start(self.rt,[NativeSubscription(s) for s in sorted(set(self.held)|set(self.entries)|{"122630"})])
        for s in self.held:
            c=self.wire_claim(s,100,Lane.PB1_PROTECTION)
            out=kr.KRRuntimeProtection.reserve(self,c,"held-"+s)
            self.assertEqual("KR_NATIVE_PROTECTION_NOT_TRIGGERED",out.status)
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
    def phase(self,name,fn):
        row=dict(name=name,sql=0,locks=0,writes=0,writer_starts=[],writer_to_commit_event_ms=[],root_calls=0)
        self.tls.phase=row;start=time.perf_counter_ns()
        try:return fn()
        finally:
            end=time.perf_counter_ns();row["wall_ms"]=(end-start)/1e6
            row["writer_to_return_ms"]=[(end-x)/1e6 for x in row.pop("writer_starts")]
            self.rows.append(row);self.tls.phase=None
    def before(self,conn,cursor,stmt,params,ctx,many):
        row=getattr(self.tls,"phase",None);root=getattr(self.tls,"root",None)
        s=stmt.lower().lstrip()
        if root is not None:
            root["sql"]+=1;root["locks"]+=int("for update" in s)
        if row is None:return
        row["sql"]+=1;row["writes"]+=int(s.startswith(("insert","update","delete")))
        row["locks"]+=int("for update" in s)
        if self.g.writer.name in s and "for update" in s:
            self.pids[row["name"]]=conn.connection.driver_connection.get_backend_pid()
            if row["name"]=="sibling_reserve":self.sibling_writer.set()
    def after(self,conn,cursor,stmt,params,ctx,many):
        row=getattr(self.tls,"phase",None)
        if row is None:return
        s=stmt.lower()
        if self.g.writer.name in s and "for update" in s:
            k=(id(conn),id(conn.get_transaction()));active=getattr(self.tls,"writer",{})
            if k not in active:
                t=time.perf_counter_ns();active[k]=t;self.tls.writer=active;row["writer_starts"].append(t)
            if self.overlap and row["name"]=="unit7_arm" and not self.writer_held.is_set():
                start=time.perf_counter_ns();self.writer_held.set()
                if not self.release.wait(5):raise RuntimeError("controlled writer overlap timeout")
                self.controlled=(time.perf_counter_ns()-start)/1e6
    def commit(self,conn):
        row=getattr(self.tls,"phase",None);active=getattr(self.tls,"writer",{})
        if row is not None:
            x=active.pop((id(conn),id(conn.get_transaction())),None)
            if x is not None:row["writer_to_commit_event_ms"].append((time.perf_counter_ns()-x)/1e6)
    def root_call(self,fn,conn,*args,**kw):
        row=getattr(self.tls,"phase",None)
        # No profile root call is counted as writer-held merely because
        # a transaction exists: require actual writer SELECT completed.
        active=getattr(self.tls,"writer",{})
        root=dict(phase=row["name"] if row else "unphased",sql=0,locks=0,
            writer_held=(id(conn),id(conn.get_transaction())) in active,terminal=False)
        self.tls.root=root;start=time.perf_counter_ns()
        if row is not None:row["root_calls"]+=1
        try:
            out=fn(conn,*args,**kw);root["terminal"]=out is not None;return out
        finally:
            root["wall_ms"]=(time.perf_counter_ns()-start)/1e6
            self.roots.append(root);self.tls.root=None
    def sibling(self):
        start=time.perf_counter_ns()
        c=self.wire_claim("086280",94,Lane.PB1_PROTECTION)
        out=self.phase("sibling_reserve",lambda:kr.KRRuntimeProtection.reserve(self,c,"sibling",contract=None,verified_stage_state=False))
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",10),(out.status,out.qty))
        p=self.phase("sibling_arm",lambda:kr.KRRuntimeProtection.arm(self,out,"086280"));self.assertIsNotNone(p)
        t=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.phase("sibling_send",lambda:self.rt.dispatch_sell_fake(p,t,verified_fresh_quote=True)))
        self.assertEqual(["sibling"],t.requests)
        self.sibling_ms=(time.perf_counter_ns()-start)/1e6;self.sibling_out=out
    def arm_with_sibling(self,kwargs):
        def arm():return self.phase("unit7_arm",lambda:self.rt.arm_infinite_add(**kwargs))
        if not self.overlap:
            p=arm();self.sibling();return p
        with ThreadPoolExecutor(max_workers=2) as pool:
            f=pool.submit(arm)
            try:
                self.assertTrue(self.writer_held.wait(2));g=pool.submit(self.sibling)
                self.assertTrue(self.sibling_writer.wait(2))
                stop=time.monotonic()+1
                with self.engine.connect() as db:
                    while time.monotonic()<stop:
                        ids=db.execute(sa.text("select pg_blocking_pids(:pid)"),dict(pid=self.pids["sibling_reserve"])).scalar_one()
                        if self.pids["unit7_arm"] in ids:self.edge=True;break
                        time.sleep(.005)
                self.assertTrue(self.edge)
            finally:self.release.set()
            p=f.result(timeout=5);g.result(timeout=5)
        return p
    def settle_sibling(self):
        out=self.sibling_out
        with self.engine.connect() as db:j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="sibling")).mappings().one()
        odno="0000000990"
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":odno}})
        args=dict(identity=out.identity,symbol="086280",attempt_id="sibling",client_key="client-sibling")
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(**args,receipt=ack))
        for q in (4,10):
            raw=dict(pdno="086280",sll_buy_dvsn_cd="01",ord_dvsn_cd="01",ord_qty="10",tot_ccld_qty=str(q),
                tot_ccld_amt=str(94*q),avg_prvs="94",odno=odno,ord_dt=self.scope.trading_date.strftime("%Y%m%d"),ord_tmd=self.now.strftime("%H%M%S"),
                market="J",rmn_qty=str(10-q),cncl_cfrm_qty="0",rjct_qty="0")
            b=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",True,True,
                "sibling-fixture",1,(raw,),raw_rows_digest((raw,)))
            d=self.rt.receipts.receive_sell(**args,broker_order_no=odno,book=b)
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d));self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
    def test_profile(self):
        root=units._read_proven_terminal_unit;eng=self.engine
        for name,fn in (("before_cursor_execute",self.before),("after_cursor_execute",self.after),("commit",self.commit)):sa.event.listen(eng,name,fn)
        start=time.perf_counter_ns()
        try:
            with patch.object(units,"_read_proven_terminal_unit",side_effect=lambda *a,**kw:self.root_call(root,*a,**kw)):
                self.exercise()
        finally:
            for name,fn in (("before_cursor_execute",self.before),("after_cursor_execute",self.after),("commit",self.commit)):sa.event.remove(eng,name,fn)
        self.assertEqual(self.overlap,self.edge)
        # Direct readback and all committed order-path roots retain their
        # separate transaction context. Actual counts captured rather than assumed.
        self.assertTrue(any(r["phase"]=="unit7_prior_readback" and not r["writer_held"] and r["terminal"] for r in self.roots))
        for name in ("unit7_reserve","unit7_arm","unit7_send","unit7_first_fill"):
            self.assertTrue(any(r["phase"]==name and r["writer_held"] and r["terminal"] for r in self.roots),name)
        print("KODEX_PRIOR_UNIT_BASELINE "+json.dumps(dict(n=self.n,overlap=self.overlap,actual_writer_edge=self.edge,
            whole_ms=(time.perf_counter_ns()-start)/1e6,sibling_ms=self.sibling_ms,controlled_ms=self.controlled,
            roots=self.roots,phases=self.rows,entries=len(self.entry_out),held=len(self.held),apps=self.apps,
            order_authority=False)),flush=True)

    def exercise(self):
        from trader.compact_core_v4.preio_fence import FakeTransport
        from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
        from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
        from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest
        from trader.settlement.schema import applications,evidence
        self.now=at(10);self.fund();w,c=self.witnesses()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.quote_claim(52000,1),w,c).status)
        ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"KR_INFINITE","c3","BUY:KR_INFINITE:UNIT:6",self.scope.trading_date)
        arm=dict(identity=ident,symbol="122630",attempt_id="add",writer_term=1,cash_snapshot_id="cash",
            custody_snapshot_id="snap",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        t=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(self.rt.arm_infinite_add(**arm),t,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        with self.engine.connect() as db:j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="add")).mappings().one()
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":"987"}})
        args=dict(identity=ident,symbol="122630",attempt_id="add",client_key="client-add")
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_buy_ack(**args,receipt=ack))
        row=dict(pdno="122630",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="02",
            ord_qty="14",tot_ccld_qty="5",tot_ccld_amt="260000",avg_prvs="52000",odno="0000000987",
            ord_tmd=self.now.strftime("%H%M%S"),market="J",ord_dvsn_cd="00",ord_unpr="52000",
            rmn_qty="9",cncl_cfrm_qty="0",rjct_qty="0")
        def book(**changes):
            raw=row|changes
            return NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
                True,True,"fixture",1,(raw,),raw_rows_digest((raw,)))
        def receive(b):return self.rt.receipts.receive_buy(**args,broker_order_no="0000000987",book=b)
        def state():
            with self.engine.connect() as db:
                return db.execute(sa.select(self.buy.kr_infinite_units)).mappings().one_or_none()
        for b in (book(pdno="005930"),book(ord_unpr="52005"),book(rmn_qty="0"),book(ord_dvsn_cd="01")):
            from trader.settlement.core import SettlementConflict
            with self.assertRaises(SettlementConflict):receive(b)
        partial=receive(book())
        self.assertIsNone(state())
        # An injected DB failure rolls back the shared native claim, exact
        # economics, strategy unit, physical custody and cash together.
        def fail(conn,cursor,statement,parameters,context,many):
            if statement.startswith("INSERT INTO cc_v4_iso_kr_infinite_units"):raise RuntimeError("unit-write-failed")
        sa.event.listen(self.engine,"before_cursor_execute",fail)
        try:
            with self.assertRaisesRegex(RuntimeError,"unit-write-failed"):self.rt.receipts.drain_buy(partial)
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail)
        self.assertIsNone(state());self.assertEqual(0,self.count(applications))
        self.restart()
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(partial))
        self.assertEqual(partial,receive(replace(book(),query_id="later-complete-query")))
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(partial))
        first=state();self.assertEqual((6,5,260_000_000000,False),(first["state"]["units_used"],first["filled_qty"],
            first["filled_cost_micros"],first["terminal"]))
        self.assertEqual("3834360",first["state"]["core_filled_notional"])
        final=book(tot_ccld_qty="14",tot_ccld_amt="727999",avg_prvs="51999",rmn_qty="0")
        d=receive(final)
        self.now=at(15,31);self.restart()
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(d))
        self.assertEqual(d,receive(final));self.assertEqual("APPLIED",self.rt.receipts.drain_buy(d))
        f=state();self.assertEqual((6,14,727_999_000000,True),(f["state"]["units_used"],f["filled_qty"],f["filled_cost_micros"],f["terminal"]))
        self.assertEqual("4302359",f["state"]["core_filled_notional"])
        self.assertAlmostEqual(51999.88888888889,f["state"]["last_buy_price"])
        self.assertTrue(f["state"]["metadata"]["fill_balance_pending"])
        with self.engine.connect() as db:
            h=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="122630")).mappings().one()
            a=db.execute(sa.select(applications)).mappings().one()
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR")).mappings().one()
        self.assertEqual((80,True),(h["holding"],h["uncertain"]))
        self.assertEqual((14,Decimal(727999)),(a["applied_qty"],a["applied_notional"]))
        self.assertTrue(cash["uncertain"]);self.assertEqual(["add"],t.requests)
        # Full paid quantity does not imply a broker spendable balance.
        from trader.compact_core_v4.kr_buy_cash_source import KRBuyCashSource,KRBuyFeeWitness,kr_buy_cash_source_digest
        from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
        from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
        broker=FinalBrokerSnapshot(self.scope,self.now,"b"*64,True,True,"KRW",Decimal(271901),
            (FinalBrokerHolding("122630",80,80),)+tuple(FinalBrokerHolding(s,10,10) for s in self.held))
        source=KRBuyCashSource(broker,final,KRBuyFeeWitness(self.account,self.scope.epoch,
            "0000000987",self.scope.trading_date,Decimal(100),"f"*64,True))
        proof=TerminalBuyCashProof("cash","cash-new",cash["revision"],1,"0000000987","KRX","KRW",
            Decimal(727999),Decimal(100),Decimal(271901),kr_buy_cash_source_digest(source),True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.rt.refresh_buy_cash(**args,proof=proof,source=source))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_custody(symbol="122630",expected_revision=h["revision"],
            previous_snapshot_id="snap",new_snapshot_id="custody-new",broker_holding=80,broker_orderable=80,verified_fresh_custody=True))
        self.assertEqual(2,self.count(evidence))
        # On the next eligible trading date, derive the canonical state from
        # exact terminal unit, broker cash release and fresh custody only.
        from datetime import date
        from trader.compact_core_v4.kr_infinite_unit_state import read_ready_prior_unit
        from trader.compact_core_v4.decision_events import Scope,DecisionWorkset
        from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
        from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
        from test_kr_session_gate import window
        self.scope=Scope("KR",self.scope.account,date(2026,12,29),self.scope.epoch)
        self.now=at(9,38,day=self.scope.trading_date)
        self.work=DecisionWorkset(self.scope,self.work.pb1_holdings,self.work.infinite_holdings,
            self.work.observation_candidates,self.work.entry_candidates)
        self.rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,protection_window=window(self.scope,"protection_day"),
            entry_window=window(self.scope),workset=self.work,clock=lambda:self.now,writer_term=1)
        self.rt._inbox.initialize(self.scope,Lane.INFINITE_PROTECTION,capacity=4,term=1)
        with self.engine.begin() as db:prior=self.phase("unit7_prior_readback",lambda:read_ready_prior_unit(db,self.buy,scope=self.scope,cycle="c3"))
        self.assertIsNotNone(prior);self.assertEqual(6,prior["state"].units_used)
        self.assertFalse(prior["state"].metadata.get("fill_balance_pending",False))
        self.current_day()
        ws=KRInfiniteCycleWitness(self.scope,prior["state"],BrokerPosition(80,80,4302359/80,51500),"portfolio",
            "KIS_NATIVE_CYCLE_RECONCILED","",False,False,True)
        ws=replace(ws,source_digest=cycle_witness_digest(ws))
        cs=KRInfiniteCashWitness(self.scope,"122630","cash-new","psbl_order","ord_psbl_cash","271901",
            Decimal(271901),Decimal(51500),self.now,"",True)
        cs=replace(cs,source_digest=cash_witness_digest(cs))
        claim=self.quote_claim(51500,1)
        altered=replace(ws,state=replace(ws.state,core_filled_notional=Decimal(4302358)))
        altered=replace(altered,source_digest=cycle_witness_digest(altered))
        options=dict(cash_snapshot_id="cash-new",custody_snapshot_id="custody-new")
        self.assertEqual("KR_INF_ADD_PRIOR_UNIT_PROOF_REQUIRED",self.reserve(claim,altered,cs,"bad-unit",**options).status)
        out=self.phase("unit7_reserve",lambda:self.reserve(claim,ws,cs,"unit7",**options))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        with self.engine.connect() as db:
            v=db.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="unit7")).mappings().one()
        self.assertEqual((7,5),(v["native_infinite_buy_proof"]["data"]["unit_no"],v["qty"]))
        ident7=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"KR_INFINITE","c3","BUY:KR_INFINITE:UNIT:7",self.scope.trading_date)
        arm7=dict(identity=ident7,symbol="122630",attempt_id="unit7",writer_term=1,cash_snapshot_id="cash-new",
            custody_snapshot_id="custody-new",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        with self.engine.begin() as db:
            db.execute(applications.update().values(applied_notional=727998))
        self.assertIsNone(self.phase("unit7_corrupt_arm",lambda:self.rt.arm_infinite_add(**arm7)))
        with self.engine.begin() as db:
            db.execute(applications.update().values(applied_notional=727999))
        p7=self.arm_with_sibling(arm7);self.assertIsNotNone(p7)
        fake7=FakeTransport();self.assertEqual("FAKE_ACK_OBSERVED",self.phase("unit7_send",lambda:self.rt.dispatch_buy_fake(p7,fake7,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)))
        with self.engine.connect() as db:j7=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="unit7")).mappings().one()
        ack7=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j7["kr_native_intent"],j7["token_digest"],
            self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":"988"}})
        args7=dict(identity=ident7,symbol="122630",attempt_id="unit7",client_key="client-unit7")
        self.rt.receipts.bind_buy_ack(**args7,receipt=ack7)
        raw7=dict(pdno="122630",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="02",
            ord_qty="5",tot_ccld_qty="5",tot_ccld_amt="257500",avg_prvs="51500",odno="0000000988",
            ord_tmd=self.now.strftime("%H%M%S"),market="J",ord_dvsn_cd="00",ord_unpr="51500",
            rmn_qty="0",cncl_cfrm_qty="0",rjct_qty="0")
        b7=NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
            True,True,"fixture7",1,(raw7,),raw_rows_digest((raw7,)))
        d7=self.phase("unit7_receive",lambda:self.rt.receipts.receive_buy(**args7,broker_order_no="0000000988",book=b7))
        self.assertEqual("APPLIED",self.phase("unit7_first_fill",lambda:self.rt.receipts.drain_buy(d7)))
        self.assertEqual("APPLIED",self.phase("unit7_replay",lambda:self.rt.receipts.drain_buy(d7)))
        f7=state();self.assertEqual((7,"4559859"),(f7["state"]["units_used"],f7["state"]["core_filled_notional"]))
        self.assertEqual(["unit7"],fake7.requests)
        self.settle_sibling()
        self.assertEqual(5,self.count(evidence));self.assertEqual(3,self.count(applications));self.assertEqual(5,self.count(self.g.receipts))
        with self.engine.connect() as db:
            apps={x["client_order_key"]:(x["applied_qty"],str(x["applied_notional"])) for x in db.execute(sa.select(applications)).mappings()}
            self.assertEqual((14,Decimal(727999)),(apps["client-add"][0],Decimal(apps["client-add"][1])))
            self.assertEqual((5,Decimal(257500)),(apps["client-unit7"][0],Decimal(apps["client-unit7"][1])))
            self.assertEqual((10,Decimal(940)),(apps["client-sibling"][0],Decimal(apps["client-sibling"][1])))
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR",self.buy.cash.c.account==self.account)).mappings().one()
            self.assertTrue(cash["uncertain"])
            holdings={x["symbol"]:x["holding"] for x in db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.account==self.account)).mappings()}
            self.assertEqual(85,holdings["122630"]);self.assertEqual(0,holdings["086280"])
            self.assertTrue(all(holdings[s]==10 for s in self.held if s!="086280"))
        self.apps=apps

