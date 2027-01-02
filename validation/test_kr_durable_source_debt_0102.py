"""Selected durable source marker, actual owned fake source/BUY/SELL, no auth."""
from dataclasses import replace
from datetime import datetime,timedelta
from decimal import Decimal
from contextlib import ExitStack
from threading import Event,Lock,local
from zoneinfo import ZoneInfo
from time import monotonic
import json,os
from types import SimpleNamespace
from unittest.mock import patch
import sqlalchemy as sa
import test_kr_native_source_debt_baseline_0102 as bl
import test_owned_native_minute_entry as f
import test_reservation_gateway as base
import test_owned_us_session_driver as wire
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.decision_payload import encode
from trader.compact_core_v4.native_minute_source_debt_diagnostic import _DynamicFixtureCaptureCatalog,_SourceDebtDiagnostic,_ReadTicket
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader import kis_wrapper as kw
from trader.kr import kis_shared_http_budget as shared
from trader.account_state import get_account_key
from trader.settlement.schema import applications,evidence

ACCOUNT=bl.ACCOUNT;NAMES=bl.NAMES;TARGET=bl.TARGET
MODE=os.environ["KR_SOURCE_DEBT_MODE"]
def canonical(v):return json.dumps(v,sort_keys=True,separators=(",",":"),allow_nan=False)

class DurableSourceDebt(bl.ActualSourceDebtBaseline):
    def setUp(self):
        f.OwnedNativeMinuteCandidate.setUp(self)
        self.enter=Event();self.go=Event();self.stage=Event();self.release_stage=Event();self.finished=Event()
        self.source_pause=Event();self.source_release=Event();self.fake_pause=Event();self.fake_release=Event()
        self.postwriter=Event();self.postwriter_release=Event()
        for e in (self.go,self.release_stage,self.enter,self.source_release,self.fake_release,self.postwriter_release):self.addCleanup(e.set)
        self.phase="initial";self.buy_result=None;self.permit=None;self.dispatch_result=None;self.entry_error=None
        self.http_calls=[];self.http_lock=Lock();self.tls=local();self.phase_clock=None
        self.normal_source_times=[];self.actual_tickets={};self.saved_rows={};self.lower_existing=False
        self.marker_begin_times=[];self.marker_complete_times=[];self.marker_reading_times=[];self.marker_open={};self.marker_lock=Lock()
        # Exact fresh synthetic numeric scope before original isolated fixture DB seed.
        orig_scope=base.Scope
        def scope_ctor(market,account,day,epoch):
            self.assertEqual(("KR","practice:fake:01",datetime(2026,12,24).date(),"epoch"),(market,account,day,epoch))
            return orig_scope(market,ACCOUNT,day,epoch)
        orig_init=IsolatedDurableDecisionInbox.initialize
        def init(inbox,scope,lane,*,capacity,term):
            if lane is Lane.ENTRY and scope.market=="KR":capacity=64
            return orig_init(inbox,scope,lane,capacity=capacity,term=term)
        orig_wire=wire.OwnedDriverTest.wire_start
        def setup_wire(w,rt,subs,**kwarg):
            rt._workset=replace(rt._workset,observation_candidates=frozenset(NAMES),entry_candidates=frozenset(NAMES))
            return orig_wire(w,rt,[*subs,*(NativeSubscription(s) for s in NAMES[1:])],**kwarg)
        source_cls=self.Source
        def fresh_source(**kwargs):
            source=source_cls(**kwargs);self.catalog=_DynamicFixtureCaptureCatalog(kwargs["runtime"]._scope,frozenset(NAMES))
            source._enable_overlap_fixture(self.catalog)
            self.debt=_SourceDebtDiagnostic(source)
            if MODE=="lower_existing":
                # Actual unmarked existing lower reservation already committed before
                # explicit selected mode; not an upgrade/repair or source authority.
                got=self.h.buy.reserve_initial_buy(**self.lower_args())
                self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",got.status);self.lower_existing=True
            self.assertTrue(self.debt.activate());self.debt.attach()
            return source
        self.Source=fresh_source
        try:
            with patch.object(base,"Scope",scope_ctor),patch.object(IsolatedDurableDecisionInbox,"initialize",init),patch.object(wire.OwnedDriverTest,"wire_start",setup_wire):
                self.setup_market("KR")
        finally:self.Source=source_cls
        self.assertEqual(ACCOUNT,self.scope.account);self.assertEqual(frozenset(NAMES),self.rt._workset.entry_candidates)
        self.assertEqual("fixture-actual-kr-source-debt",self.catalog._generation)
        original_begin=self.debt.begin;original_complete=self.debt.complete
        def measured_begin(owner,st,symbol):
            start=monotonic();status,ticket=original_begin(owner,st,symbol);end=monotonic()
            with self.marker_lock:
                self.marker_begin_times.append((self.phase,symbol,status,(end-start)*1000))
                if ticket is not None:self.marker_open[ticket.read_token]=end
            return status,ticket
        def measured_complete(owner,ticket,stage,staged):
            start=monotonic();ok=original_complete(owner,ticket,stage,staged);end=monotonic()
            with self.marker_lock:
                self.marker_complete_times.append((self.phase,ticket.symbol,ok,(end-start)*1000))
                if ticket.read_token in self.marker_open:self.marker_reading_times.append((self.phase,ticket.symbol,ok,(end-self.marker_open.pop(ticket.read_token))*1000))
            return ok
        self.debt.begin=measured_begin;self.debt.complete=measured_complete
        self.open=self.rt._entry.window.market_open
        self.set_now(self.open+timedelta(minutes=38,seconds=8))
        self.phase_clock=(self.h.t.now-timedelta(seconds=2),monotonic())
        self.api=object.__new__(kw.KisAPI);a=self.api
        a.env="practice";a.CANO="00000000";a.ACNT_PRDT_CD="01"
        self.assertEqual(ACCOUNT,get_account_key(env="practice",kis=a));self.assertEqual(ACCOUNT,get_account_key(env="practice"))
        a._safe_attempts=1;a._safe_max_seconds=18.;a._safe_backoff_base=1.2;a._safe_backoff_cap=8.
        a._limiter=SimpleNamespace(wait=lambda *x,**k:None);a._headers=lambda tr:{"tr_id":tr}
        a._rate_limit_safe_enabled=lambda:False;a._wait_for_http_gap=lambda *x,**k:None;a._wait_before_data_request=lambda *x,**k:None
        a.session=SimpleNamespace(request=self.fake_get)
        gate=SimpleNamespace(acquire=lambda **k:0.0,set_global_cooldown=lambda *a,**k:None)
        stack=ExitStack();self.addCleanup(stack.close)
        stack.enter_context(patch.dict(os.environ,{"KIS_DATA_RETRY_MAX":"1","PB1_KIS_RATE_LIMIT_SAFE":"0","STRATEGY_MODE":"",
            "DIAG_KIS_CALLS_ENABLED":"1","FORCE_HTTP":"1","KR_PB1_OBSERVER_ONLY":"0","KR_KIS_NATIVE_HTTP_AUDIT":"1"},clear=False))
        for k,func in (("get_kis_gate",lambda:gate),("_breaker_check",lambda *a,**k:(False,None)),
            ("_breaker_record_temp_failure",lambda *a,**k:None),("_breaker_record_success",lambda *a,**k:None),
            ("kis_http_allowed",lambda *a,**k:True)):stack.enter_context(patch.object(kw,k,func))
        stack.enter_context(patch.object(shared,"enabled",lambda *a,**k:False))
        if MODE=="reserve_post":
            original=self.h.buy.reserve_initial_buy
            def postwriter(**kwargs):
                result=original(**kwargs)
                if kwargs.get("attempt_id")=="a" and result.status=="CASH_RESERVED_NOT_DISPATCH_AUTHORIZED":
                    self.assertIsNotNone(kwargs.get("_conn"));self.assertTrue(kwargs["_conn"].in_transaction())
                    self.postwriter.set();self.assertTrue(self.postwriter_release.wait(15))
                return result
            stack.enter_context(patch.object(self.h.buy,"reserve_initial_buy",side_effect=postwriter))
        if MODE=="final_busy":
            original=self.h.buy_fake._send
            def fake_boundary(attempt):
                self.assertEqual("a",attempt);self.fake_pause.set();self.assertTrue(self.fake_release.wait(15));return original(attempt)
            stack.enter_context(patch.object(self.h.buy_fake,"_send",side_effect=fake_boundary))
    def lower_args(self):
        keys=("identity","attempt_id","client_order_key","qty","limit_price","fee_buffer","currency","writer_term","cash_snapshot_id","custody_snapshot_id","verified_fresh_cash","verified_entry_authorized")
        return dict(scope=self.scope,symbol=TARGET,**{k:self.h.buy_args[k] for k in keys})
    def lower_mode_guard(self,existing=False):
        from trader.compact_core_v4.buy_preio_fence import IsolatedBuyPreIOFence
        if not existing:
            got=self.h.buy.reserve_initial_buy(**self.lower_args());self.assertEqual("KR_NATIVE_SOURCE_DEBT_UNPROVEN",got.status)
            self.assertIsNone(self.target_state()["reserved"]);return
        gate=IsolatedBuyPreIOFence(self.h.buy);seen=[];old=gate._source_debt_current
        with self.h.engine.connect() as c:
            r=c.execute(sa.select(self.h.buy.reserved).where(self.h.buy.reserved.c.attempt_id=="a")).mappings().one()
            self.assertIs(r["native_kr_order_required"],False);self.assertIsNone(r["native_source_debt_digest"])
        def record(c,p):
            ok=old(c,p);seen.append(ok);return ok
        with patch.object(gate,"_source_debt_current",side_effect=record):
            self.assertIsNone(gate.arm(scope=self.scope,**self.h.buy_arm))
        self.assertEqual([False],seen);self.assertIsNone(self.target_state()["journal"])
    def projected(self):
        anchor,start=self.phase_clock
        return anchor+timedelta(seconds=monotonic()-start)
    def row(self,i,corrected=False):
        p=40 if i<30 else 20+i%8
        c=p-1 if corrected else p
        return dict(stck_bsop_date=self.scope.trading_date.strftime("%Y%m%d"),
            stck_cntg_hour=(self.open+timedelta(minutes=i)).astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),
            stck_prpr=str(c),cntg_vol=str(100 if i<30 else 180),stck_oprc=str(p),stck_hgpr=str(p+.1),stck_lwpr=str(p-1))
    def fake_get(self,method,url,**kwargs):
        ctx=self.tls.ctx;ticket=ctx["ticket"];symbol=ctx["symbol"]
        self.assertEqual("GET",method);self.assertIs(self.debt.ticket(symbol),ticket)
        self.assertTrue(self.debt.attest_reading(ticket)) # actual independent durable readback BEFORE physical fake callback
        params=kwargs["params"];tr=kwargs["headers"]["tr_id"]
        raw=canonical(dict(rt_cd="0",output2=ctx["rows"])).encode()
        with self.http_lock:self.http_calls.append((ctx["phase"],symbol,ticket.read_token,monotonic()))
        if ctx["phase"]=="paused" and symbol==TARGET:
            self.source_pause.set();self.assertTrue(self.source_release.wait(15))
        response=SimpleNamespace(status_code=200,text=raw.decode(),content=raw,headers={},json=lambda:json.loads(raw),raise_for_status=lambda:None)
        cap=self.catalog.capture_raw(ticket,symbol,params=params,tr_id=tr,url=url,raw=raw,response=response,market_boundary=self.projected())
        ctx["capture"]=cap
        return response
    def fetch(self,symbol,indices,ticket,corrected=False):
        phase=self.phase
        ctx=dict(ticket=ticket,symbol=symbol,phase=phase,rows=[self.row(i,corrected and i==37) for i in indices])
        self.tls.ctx=ctx
        hour=self.projected().astimezone(bl.datetime.fromisoformat("2026-12-24T00:00:00+09:00").tzinfo).strftime("%H%M%S")
        data=self.api.get_intraday_candles_today(symbol,start_hhmm=hour,attempts=1)
        self.assertIn("capture",ctx)
        return self.catalog.finish_capture(ctx["capture"],data,self.projected(),self.Record)
    def read(self,scope,symbol,after):
        self.assertEqual(scope,self.scope);self.assertIn(symbol,NAMES)
        ticket=self.debt.ticket(symbol);self.assertIsNotNone(ticket)
        started=monotonic();self.actual_tickets[symbol]=ticket
        if self.phase=="initial":
            if symbol!=TARGET:self.assertTrue(self.enter.wait(10))
            rows=self.fetch(symbol,range(30),ticket)+self.fetch(symbol,range(30,38),ticket)
            self.saved_rows[symbol]=rows
        elif self.phase=="correction" and symbol==TARGET:
            rows=self.fetch(symbol,[37],ticket,corrected=True)
        elif symbol==TARGET and self.phase=="omitted_page":
            omitted=self.fetch(symbol,[37],ticket,corrected=True);self.assertEqual(1,len(omitted))
            rows=self.fetch(symbol,range(8,38),ticket) # hide entire actual known correction page
        elif symbol==TARGET and self.phase=="old_replay":rows=self.saved_rows[symbol][-1:]
        elif symbol==TARGET and self.phase=="empty":rows=()
        else:
            rows=self.fetch(symbol,range(8,38),ticket) # actual fresh coherent complete native page
        self.normal_source_times.append((self.phase,symbol,(monotonic()-started)*1000))
        return self.Batch(self.scope,symbol,self.catalog._source,self.catalog._generation,after,rows,True,True)
    def evaluate_entry(self,claim):
        self.callback_calls.append(claim)
        if claim.item.event.symbol!=TARGET:return
        self.target_claim=claim;self.enter.set()
        try:
            self.assertTrue(self.go.wait(20));h=self.h
            if MODE=="lower_existing":self.lower_mode_guard(existing=True);return
            self.buy_result=self.rt.reserve_verified_entry(claim,**(h.buy_args|{"gate":h.w.gate}))
            if MODE in ("reserve","reserve_post","controls","unknown","precommit","complete_unknown","omitted_page","old_replay","empty"):
                self.assertEqual("KR_NATIVE_SOURCE_DEBT_UNPROVEN",self.buy_result.status);return
            self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.buy_result.status)
            if MODE=="arm":self.stage.set();self.assertTrue(self.release_stage.wait(20))
            self.permit=self.rt.arm_buy(**h.buy_arm)
            if MODE=="arm":self.assertIsNone(self.permit);return
            self.assertIsNotNone(self.permit)
            if MODE in ("final","final_busy"):self.stage.set();self.assertTrue(self.release_stage.wait(20))
            self.dispatch_result=self.rt.dispatch_buy_fake(self.permit,h.buy_fake,
                verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
            if MODE=="final":
                self.assertEqual("FINAL_KR_SOURCE_DEBT_FENCED",self.dispatch_result)
                self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_buy_fake(self.permit,h.buy_fake,
                    verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True));return
            self.assertEqual("FAKE_ACK_LOST",self.dispatch_result)
        except BaseException as exc:
            self.entry_error=repr(exc);raise
        finally:self.finished.set()
    def marker(self,symbol=TARGET):
        with self.debt.engine.connect() as c:
            row=self.debt._row(c,symbol)
            return None if row is None else dict(row)
    def read_count(self,symbol=TARGET):
        with self.http_lock:return sum(1 for _,s,_,_ in self.http_calls if s==symbol)
    def advance(self,phase,step,*,after_seconds=15,anchor_seconds=13.05):
        self.phase=phase;self.phase_clock=(self.open+timedelta(minutes=38,seconds=anchor_seconds),monotonic())
        self.set_now(self.open+timedelta(minutes=38,seconds=after_seconds));self.clock[0]=float(step)
    def submit_clock(self,attempt):
        with self.h.engine.connect() as db:
            j=db.execute(sa.select(self.h.g.dispatch_journal.c.kr_native_intent).where(self.h.g.dispatch_journal.c.attempt_id==attempt)).scalar_one()
            return datetime.fromisoformat(j["submitted_at"])
    def settle_buy(self):
        h=self.h;buyer=h.ack(h.buy_ident,TARGET,"a","0000000412",buy=True);ds=[]
        for qty,amount,avg in ((1,24,24),(2,49,24)):
            book=h.native_book(TARGET,"0000000412",2,qty,amount,avg,buy=True,limit_price=25,submit_time=self.submit_clock("a"))
            d=self.rt.receipts.receive_buy(identity=h.buy_ident,symbol=TARGET,attempt_id="a",client_key=buyer,broker_order_no="0000000412",book=book);ds.append(d)
            def settled():
                with h.engine.connect() as db:return db.execute(sa.select(h.buy.reserved.c.filled_qty).where(h.buy.reserved.c.attempt_id=="a")).scalar_one()==qty
            self.until(settled,seconds=15)
        self.assertEqual(2,len(set(ds)));return ds
    def restart_denial(self):
        # After verified STOP, reconnect engine/runtime objects (same isolated
        # DB), do not create a fresh physical owner or fake prior source proof.
        eng=self.h.engine;eng.dispose();g=IsolatedReservationGateway(eng);cash=IsolatedBuyCashGate(g)
        rt=IsolatedKRSessionRuntime(gateway=g,cash_gate=cash,protection_window=self.rt._protection.window,entry_window=self.rt._entry.window,
            workset=self.rt._workset,clock=lambda:self.h.t.now,writer_term=self.rt._writer_term)
        source=self.Source(runtime=rt,read_minutes=self.read,evaluate_entry=self.evaluate_entry,clock=lambda:self.clock[0],interval=5)
        source._enable_overlap_fixture(_DynamicFixtureCaptureCatalog(self.scope,frozenset(NAMES)))
        new=_SourceDebtDiagnostic(source)
        self.assertFalse(new.activate())
        self.assertIsNone(source._owner)
    def no_default_downgrade(self):
        # Scoped disposable fault: even both marker columns removed from a
        # CREATED native reservation, default modified artifact checks mode row.
        h=self.h;t=h.buy.reserved;o=self.rt._buy.outcomes;fence=self.rt._buy_fence
        with h.engine.begin() as c:
            old=c.execute(sa.select(t.c.native_source_debt_digest).where(t.c.attempt_id=="a")).scalar_one()
            other,base_digest=c.execute(sa.select(o.c.native_source_debt_digest,o.c.native_source_debt_base_digest).where(o.c.attempt_id=="a")).one()
            self.assertEqual(old,other);self.assertRegex(old,"[0-9a-f]{64}");self.assertRegex(base_digest,"[0-9a-f]{64}")
            c.execute(t.update().where(t.c.attempt_id=="a").values(native_source_debt_digest=None))
            c.execute(o.update().where(o.c.attempt_id=="a").values(native_source_debt_digest=None,native_source_debt_base_digest=None))
        try:
            self.assertIsNone(self.rt.arm_buy(**h.buy_arm)) # mandatory selected mode cannot silently reinterpret stripped marker
            with patch.object(fence,"_source_debt_fence",None):
                source_check=fence._source_debt_current;checks=[]
                def observed(c,p):
                    ok=source_check(c,p);checks.append(ok);return ok
                with patch.object(fence,"_source_debt_current",side_effect=observed):
                    self.assertIsNone(self.rt.arm_buy(**h.buy_arm))
                self.assertEqual([False],checks)
        finally:
            with h.engine.begin() as c:
                c.execute(t.update().where(t.c.attempt_id=="a").values(native_source_debt_digest=old))
                c.execute(o.update().where(o.c.attempt_id=="a").values(native_source_debt_digest=other,native_source_debt_base_digest=base_digest))
        self.assertEqual("CREATED",self.target_state()["attempt"][0]);self.assertIsNone(self.target_state()["journal"])
    def pre_reserve_rehash_denial(self,claim):
        # Exact actual held source event, no reservation. Coherent link body
        # rehash must not become a fresh native evidence commitment.
        from hashlib import sha256
        h=self.h;links=self.debt.links;before=self.debt.snapshot_claim(claim)
        self.assertIsNotNone(before)
        with h.engine.begin() as c:
            old=dict(c.execute(sa.select(links).where(links.c.identity==claim.identity)).mappings().one())
            body=dict(old["body"]);body["plan_digest"]="f"*64;self.assertNotEqual(body,old["body"])
            fake=sha256(canonical(body).encode()).hexdigest()
            c.execute(links.update().where(links.c.identity==claim.identity).values(body=body,witness_digest=fake))
        try:
            self.assertIsNone(self.debt.snapshot_claim(claim))
            denied=self.rt.reserve_verified_entry(claim,**(h.buy_args|{"gate":h.w.gate}))
            self.assertEqual("KR_NATIVE_SOURCE_DEBT_UNPROVEN",denied.status);self.assertIsNone(self.target_state()["reserved"])
        finally:
            with h.engine.begin() as c:c.execute(links.update().where(links.c.identity==claim.identity).values(body=old["body"],witness_digest=old["witness_digest"]))
        self.assertEqual(before,self.debt.snapshot_claim(claim))
    def coherent_link_rehash_denial(self,claim):
        # Disposable source witness/markers coherently changed, original frozen
        # native evidence untouched. Actual preIO `_native` must deny.
        from hashlib import sha256
        h=self.h;f=self.rt._buy_fence;o=self.rt._buy.outcomes;r=h.buy.reserved;links=self.debt.links
        with h.engine.begin() as c:
            old=c.execute(sa.select(links).where(links.c.identity==claim.identity)).mappings().one()
            old=dict(old);body=dict(old["body"]);body["plan_digest"]="f"*64
            self.assertNotEqual(old["body"],body)
            fake=sha256(canonical(body).encode()).hexdigest()
            self.assertNotEqual(fake,old["witness_digest"])
            c.execute(links.update().where(links.c.identity==claim.identity).values(body=body,witness_digest=fake))
            c.execute(o.update().where(o.c.attempt_id=="a").values(native_source_debt_digest=fake))
            c.execute(r.update().where(r.c.attempt_id=="a").values(native_source_debt_digest=fake))
        try:
            check=f._native;seen=[]
            def observe(*args,**kwargs):
                got=check(*args,**kwargs);seen.append(got);return got
            with patch.object(f,"_native",side_effect=observe):self.assertIsNone(self.rt.arm_buy(**h.buy_arm))
            self.assertEqual([False],seen)
            self.assertIsNone(self.target_state()["journal"])
        finally:
            with h.engine.begin() as c:
                c.execute(links.update().where(links.c.identity==claim.identity).values(body=old["body"],witness_digest=old["witness_digest"]))
                c.execute(o.update().where(o.c.attempt_id=="a").values(native_source_debt_digest=old["witness_digest"]))
                c.execute(r.update().where(r.c.attempt_id=="a").values(native_source_debt_digest=old["witness_digest"]))
    def test_selected_durable_marker(self):
        self.assertIn(MODE,("reserve","arm","final","positive","controls","unknown","precommit","complete_unknown","reserve_post","final_busy","omitted_page","old_replay","empty","lower_existing"))
        self.assertTrue(self.driver.start());self.assertTrue(self.enter.wait(12))
        self.until(lambda:all(self.source.health()[s]["offered"]==1 and not self.source.health()[s]["active"] for s in NAMES),seconds=20)
        claim=self.target_claim;self.assertEqual(TARGET,claim.item.event.symbol)
        self.assertEqual(16,len(self.http_calls));self.assertTrue(all(self.marker(s)["state"]=="CURRENT" and self.marker(s)["revision"]==38 for s in NAMES))
        self.assertTrue(self.source._valid_entry(TARGET,claim.identity,encode(claim.item)[1]))
        witness=self.debt.snapshot_claim(claim);self.assertIsNotNone(witness)
        self.set_now(self.open+timedelta(minutes=38,seconds=13));self.healthy_hold();q=self.fresh_candidate_quote()
        if MODE!="lower_existing":self.lower_mode_guard()
        if MODE=="positive":self.pre_reserve_rehash_denial(claim)
        start=monotonic();boundary=None;busy_no_get=False;postwriter_rollback=False;unknown_no_get=False;mode_downgrade=False;quote_wall_age=None
        if MODE in ("arm","final","final_busy"):
            self.go.set();self.assertTrue(self.stage.wait(15),self.entry_error)
        if MODE=="reserve_post":
            self.go.set();self.assertTrue(self.postwriter.wait(15),self.entry_error)
        before=self.target_state()
        if MODE=="arm":self.coherent_link_rehash_denial(claim)
        if MODE in ("reserve","reserve_post","controls","unknown","precommit","complete_unknown","positive","omitted_page","old_replay","empty"):self.assertIsNone(before["reserved"])
        elif MODE in ("arm","lower_existing"):self.assertEqual(("CREATED",None),before["attempt"]);self.assertIsNone(before["journal"])
        else:self.assertEqual(("UNRESOLVED",None),before["attempt"]);self.assertEqual("POSSIBLE_SEND",before["journal"])
        if MODE=="final_busy":
            # Real original account-writer-held fake boundary. Marker SHARE
            # remains through callback; source read NOWAIT must not GET.
            self.release_stage.set();self.assertTrue(self.fake_pause.wait(15))
            old=self.read_count();self.advance("coherent",6.)
            self.until(lambda:self.source.health()[TARGET]["status"]=="MINUTE_SOURCE_MARKER_BUSY",seconds=15)
            self.assertEqual(old,self.read_count());self.assertEqual("CURRENT",self.marker()["state"]);busy_no_get=True
            self.fake_release.set();self.assertTrue(self.finished.wait(15),self.entry_error)
            self.assertIsNone(self.entry_error);self.assertEqual("FAKE_ACK_LOST",self.dispatch_result)
            self.until(lambda:all(self.source.health()[s]["calls"]==2 and not self.source.health()[s]["active"] for s in NAMES[1:]),seconds=15)
            # Actual same-symbol read can now retry at next virtual due.
            self.advance("coherent",12.,after_seconds=22,anchor_seconds=20.05)
            self.until(lambda:self.source.health()[TARGET]["calls"]==2 and not self.source.health()[TARGET]["active"],seconds=15)
            self.assertGreater(self.read_count(),old)
            self.assertEqual("CURRENT",self.marker()["state"])
            s,selected,boundary=self.hard_sibling()
        elif MODE=="complete_unknown":
            old=self.read_count()
            def uncertain_complete(ticket):
                if ticket.symbol==TARGET:
                    self.source_pause.set();self.assertTrue(self.source_release.wait(15))
                    raise RuntimeError("fixture lost response after actual source completion commit")
            self.debt._fixture_after_complete_commit=uncertain_complete
            self.advance("coherent",6.)
            self.assertTrue(self.source_pause.wait(15))
            try:
                self.assertEqual(old+1,self.read_count());self.assertEqual("CURRENT",self.marker()["state"])
                self.assertTrue(self.source._valid_entry(TARGET,claim.identity,encode(claim.item)[1]))
                self.assertIsNone(self.debt.snapshot_claim(claim))
                self.fresh_candidate_quote();self.go.set()
                self.assertTrue(self.finished.wait(15),self.entry_error);self.assertIsNone(self.entry_error)
                self.assertIsNone(self.target_state()["reserved"])
                s,selected,boundary=self.hard_sibling()
            finally:self.source_release.set()
            self.until(lambda:self.source.health()[TARGET]["status"]=="MINUTE_SOURCE_MARKER_UNPROVEN" and not self.source.health()[TARGET]["active"],seconds=15)
            self.assertEqual("UNPROVEN",self.marker()["state"]);self.assertFalse(self.source._valid_entry(TARGET,claim.identity,encode(claim.item)[1]))
        elif MODE in ("unknown","precommit"):
            old=self.read_count()
            if MODE=="unknown":
                def uncertain(ticket):
                    if ticket.symbol==TARGET:raise RuntimeError("fixture lost response after actual source marker commit")
                self.debt._fixture_after_begin_commit=uncertain
            else:
                # Actual SQLAlchemy commit event before driver commit.
                from sqlalchemy import event
                from threading import current_thread
                def track(conn,cursor,stmt,params,ctx,many):
                    if "UPDATE cc_v4_iso_kr_minute_source_debt" in stmt and TARGET in str(params) and current_thread().name.startswith("cc-v4-minute:"):
                        conn.info["fixture_cancel_source_commit"]=True
                def fail(conn):
                    if conn.info.pop("fixture_cancel_source_commit",False):raise RuntimeError("fixture pre-DBAPI commit interruption")
                event.listen(self.debt.engine,"before_cursor_execute",track);event.listen(self.debt.engine,"commit",fail)
            self.advance("coherent",6.)
            self.until(lambda:self.source.health()[TARGET]["status"]=="MINUTE_SOURCE_MARKER_UNPROVEN",seconds=15)
            self.assertEqual(old,self.read_count());unknown_no_get=True
            if MODE=="precommit":
                event.remove(self.debt.engine,"before_cursor_execute",track);event.remove(self.debt.engine,"commit",fail)
                self.assertEqual("CURRENT",self.marker()["state"])
                # No new GET/knowledge, existing old CURRENT remains valid;
                # deliberately source row busy while reserve after original
                # cash writer would otherwise pass (typed rollback).
                hold=self.debt.engine.connect();tx=hold.begin()
                self.addCleanup(hold.close);self.addCleanup(tx.rollback)
                hold.execute(sa.select(self.debt.state).where(self.debt._where(TARGET)).with_for_update()).one()
            else:self.assertEqual("READING",self.marker()["state"])
            self.fresh_candidate_quote()
            # Precommit failed with old CURRENT: reserve's actual preliminary
            # read can see it, then final after-writer SHARE NOWAIT fails.
            self.go.set()
            self.assertTrue(self.finished.wait(15),self.entry_error);self.assertIsNone(self.entry_error)
            if MODE=="precommit":tx.rollback();hold.close()
            self.assertIsNone(self.target_state()["reserved"])
            s,selected,boundary=self.hard_sibling()
        elif MODE in ("omitted_page","old_replay","empty"):
            old=self.read_count();self.advance(MODE,6.)
            self.until(lambda:not self.source.health()[TARGET]["active"] and self.marker()["state"]==("BLOCKED" if MODE=="omitted_page" else "UNPROVEN"),seconds=15)
            self.assertEqual(old+(2 if MODE=="omitted_page" else 0),self.read_count())
            self.assertFalse(self.source._valid_entry(TARGET,claim.identity,encode(claim.item)[1]))
            self.assertIsNone(self.debt.snapshot_claim(claim));self.assertEqual(38,self.marker()["revision"])
            self.fresh_candidate_quote();self.go.set();self.assertTrue(self.finished.wait(15),self.entry_error);self.assertIsNone(self.entry_error)
            s,selected,boundary=self.hard_sibling()
        elif MODE=="lower_existing":
            self.assertTrue(self.lower_existing);self.go.set()
            self.assertTrue(self.finished.wait(15),self.entry_error);self.assertIsNone(self.entry_error)
            s,selected,boundary=self.hard_sibling()
        elif MODE=="controls":
            # Busy source pre-read with actual exact SHARE lock. No target GET.
            old=self.read_count();hold=self.debt.engine.connect();tx=hold.begin()
            hold.execute(sa.select(self.debt.state).where(self.debt._where(TARGET)).with_for_update(read=True)).one()
            try:
                self.advance("coherent",6.)
                self.until(lambda:self.source.health()[TARGET]["status"]=="MINUTE_SOURCE_MARKER_BUSY",seconds=15)
                self.assertEqual(old,self.read_count());self.assertEqual("CURRENT",self.marker()["state"]);busy_no_get=True
            finally:tx.rollback();hold.close()
            self.until(lambda:all(not self.source.health()[s]["active"] for s in NAMES))
            # Actual delayed fake source response with durable READING, no
            # writer held. Target original event still locally valid.
            self.advance("paused",12.,after_seconds=23,anchor_seconds=20.05)
            self.assertTrue(self.source_pause.wait(15))
            try:
                self.assertEqual("READING",self.marker()["state"])
                self.assertTrue(self.source._valid_entry(TARGET,claim.identity,encode(claim.item)[1]))
                self.assertIsNone(self.debt.snapshot_claim(claim))
                self.fresh_candidate_quote();self.go.set()
                self.assertTrue(self.finished.wait(15),self.entry_error);self.assertIsNone(self.entry_error)
                self.assertIsNone(self.target_state()["reserved"])
                s,selected,boundary=self.hard_sibling() # no source/account writer lock across actual blocked GET
            finally:self.source_release.set()
            self.until(lambda:self.marker()["state"]=="CURRENT" and not self.source.health()[TARGET]["active"],seconds=15)
            self.assertEqual(witness,self.debt.snapshot_claim(claim))
            self.assertEqual(38,self.marker()["revision"]);self.assertEqual(3,self.read_count())
        else:
            self.advance("coherent" if MODE=="positive" else "correction",6.)
            self.until(lambda:not self.source.health()[TARGET]["active"] and
                self.marker()["state"]==("CURRENT" if MODE=="positive" else "BLOCKED"),seconds=15)
            self.until(lambda:all(self.source.health()[s]["calls"]==2 and not self.source.health()[s]["active"] and
                self.marker(s)["state"]=="CURRENT" for s in NAMES[1:]),seconds=15)
            if MODE=="positive":
                self.assertEqual(witness,self.debt.snapshot_claim(claim))
                self.assertEqual(38,self.marker()["revision"])
                self.fresh_candidate_quote()
            else:
                self.assertTrue(self.source.health()[TARGET]["rebuild_required"])
                self.assertFalse(self.source._valid_entry(TARGET,claim.identity,encode(claim.item)[1]))
                self.assertIsNone(self.debt.snapshot_claim(claim))
                if MODE=="reserve":self.fresh_candidate_quote()
                else:self.assertLessEqual(self.h.t.now,min(q.event.source_at,q.event.observed_at)+timedelta(seconds=3))
            if MODE=="reserve_post":
                # Source row-only correction commits while original writer
                # txn still holds its uncommitted cash reservation.
                self.assertFalse(self.finished.is_set());self.assertIsNone(self.target_state()["reserved"])
                quote_wall_age=monotonic()-self.quote_wall
                self.assertLessEqual(quote_wall_age,2., "actual correction within original native quote budget")
                self.postwriter_release.set();self.assertTrue(self.finished.wait(15),self.entry_error)
                self.assertIsNone(self.entry_error);self.assertIsNone(self.target_state()["reserved"]);postwriter_rollback=True
                s,selected,boundary=self.hard_sibling()
            else:
                s,selected,boundary=self.hard_sibling()
                if MODE in ("reserve","arm","final"):
                    quote_wall_age=monotonic()-self.quote_wall
                    self.assertLessEqual(quote_wall_age,2., "actual correction within original native quote budget")
                self.go.set();self.release_stage.set()
                self.assertTrue(self.finished.wait(15),self.entry_error);self.assertIsNone(self.entry_error)
        self.assertIsNone(self.entry_error)
        self.assertEqual(1,len(self.h.fake.requests))
        endstate=self.target_state()
        if MODE in ("reserve","reserve_post","controls","unknown","precommit","complete_unknown","omitted_page","old_replay","empty"):
            self.assertEqual(dict(reserved=None,attempt=None,journal=None),endstate)
        elif MODE in ("arm","lower_existing"):
            self.assertEqual(dict(reserved=(2,0,False),attempt=("CREATED",None),journal=None),endstate)
        elif MODE=="final":
            self.assertEqual(dict(reserved=(2,0,False),attempt=("UNRESOLVED",None),journal="POSSIBLE_SEND"),endstate)
        else:self.assertEqual(dict(reserved=(2,0,False),attempt=("UNRESOLVED",None),journal="FAKE_ACK_LOST"),endstate)
        positive=MODE in ("positive","final_busy")
        self.assertEqual(["a"] if positive else [],self.h.buy_fake.requests)
        if MODE=="arm": # prove no legacy mode fallback before unrelated cash becomes uncertain
            with self.h.engine.connect() as db:self.assertFalse(db.execute(sa.select(self.h.buy.cash.c.uncertain).where(self.h.buy.cash.c.market=="KR")).scalar_one())
            self.no_default_downgrade();mode_downgrade=True
        if MODE=="positive":
            # Real prior fake BUY sent while CURRENT. Later known source
            # correction must not reinterpret its original ACK/fill history.
            self.advance("correction",12.,after_seconds=22,anchor_seconds=20.05)
            self.until(lambda:self.marker()["state"]=="BLOCKED" and not self.source.health()[TARGET]["active"],seconds=15)
            self.assertTrue(self.source.health()[TARGET]["rebuild_required"])
            self.assertEqual("FAKE_ACK_LOST",self.target_state()["journal"])
        buy_digests=self.settle_buy() if positive else ()
        # Original sibling native partial/full settlement after independent BUY
        # outcome; baseline helper expects SELL only so do equivalent check with
        # prior BUY if positive.
        if positive:
            h=self.h;client=h.ack(selected.identity,s,selected.attempt_id,"0000000411");sell=[]
            for qty,amount in ((4,376),(10,940)):
                d=self.rt.receipts.receive_sell(identity=selected.identity,symbol=s,attempt_id=selected.attempt_id,client_key=client,
                    broker_order_no="0000000411",book=h.native_book(s,"0000000411",10,qty,amount,94,submit_time=self.submit_clock(selected.attempt_id)));sell.append(d)
                def settled():
                    with h.engine.connect() as db:return db.execute(sa.select(h.g.reservations.c.filled).where(h.g.reservations.c.attempt_id==selected.attempt_id)).scalar_one()==qty
                self.until(settled,seconds=15)
            with h.engine.connect() as db:self.assertCountEqual([("SELL",10,Decimal(940)),("BUY",2,Decimal(49))],
                db.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all())
        else:sell=self.settle_sibling(s,selected)
        # Stale completed read ticket cannot mutate current marker.
        stale=self.actual_tickets[TARGET];state=self.marker()
        self.until(lambda:not self.source.health()[TARGET]["active"],seconds=15)
        self.assertFalse(self.debt.reject(self.driver,stale,"MINUTE_REBUILD_REQUIRED"))
        self.assertEqual(state,self.marker())
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        for d in sell:self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        for d in buy_digests:self.assertEqual("APPLIED",self.rt.receipts.drain_buy(d))
        self.assertEqual(2 if positive else 1,self.h.count(applications));self.assertEqual(4 if positive else 2,self.h.count(evidence))
        self.restart_denial()
        self.assertTrue(self.marker()["state"] in ("CURRENT","BLOCKED","READING","UNPROVEN"))
        normal=[x[2] for x in self.normal_source_times if x[0] in ("initial","coherent")]
        print("KR_DURABLE_SOURCE_DEBT_RESULT "+canonical(dict(mode=MODE,holds=self.load,active_candidates=8,
            fake_buy=1 if positive else 0,target_before=before,target_after=endstate,source_state=self.marker()["state"],
            source_http=len(self.http_calls),target_http=self.read_count(),source_ms=normal,sibling_ms=boundary,
            marker_begin_ms=self.marker_begin_times,marker_complete_ms=self.marker_complete_times,marker_reading_ms=self.marker_reading_times,
            source_busy_no_get=busy_no_get,unknown_no_get=unknown_no_get,postwriter_rollback=postwriter_rollback,
            default_downgrade_denied=mode_downgrade,coherent_link_rehash_denied=(MODE=="arm"),pre_reserve_link_rehash_denied=(MODE=="positive"),restart_denied=True,stale_ticket_denied=True,lower_mode_deny=True,
            sibling_sell=1,sibling_gross=940,target_gross=49 if positive else None,historical_ack_after_correction=(MODE=="positive"),source_auth=False,actual_orders=0,
            phase_wall_ms=(monotonic()-start)*1000,quote_wall_age_ms=None if quote_wall_age is None else quote_wall_age*1000)))
