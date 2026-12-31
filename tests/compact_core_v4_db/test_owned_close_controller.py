"""Actual autonomous isolated CLOSE lifecycle, native late receipts and source fences."""
from datetime import timedelta
from dataclasses import replace
from threading import Event,Lock
from time import monotonic,sleep
from unittest.mock import patch
import sqlalchemy as sa

import owned_close_controller_fixture as fixture
from trader.compact_core_v4.owned_close_controller import IsolatedOwnedCloseController,OriginalCloseAccount,_CloseCashContext
from trader.compact_core_v4.ws_owner import WSOwner,WSPhase
from trader.compact_core_v4.boundary_recovery import RecoverySourceUnavailable


class AutomaticCloseCandidate(fixture.OwnedCloseFixture):
    def wait(self,predicate,*,seconds=18,controller=None):
        deadline=monotonic()+seconds
        while monotonic()<deadline:
            if predicate():return
            sleep(.02)
        self.fail("autonomous CLOSE timeout: "+str(controller.health() if controller else ""))

    def cash_state(self,v):
        b=v["buy"].cash
        with v["g"].engine.connect() as db:
            return dict(db.execute(sa.select(b).where(b.c.market==v["market"],b.c.account==v["account"])).mappings().one())

    def launch(self,v,*,block_first=False,modify_pair=None,modify_book=None):
        calls=[];lock=Lock();active=[0];maximum=[0];entered=Event();release=Event()
        self.addCleanup(release.set)
        def enter(scope,kind):
            self.assertEqual(scope,v["scope"])
            with lock:
                calls.append(kind);active[0]+=1;maximum[0]=max(maximum[0],active[0])
        def leave():
            with lock:active[0]-=1
        def account(scope):
            enter(scope,"ACCOUNT")
            try:
                with lock:first=calls.count("ACCOUNT")==1
                if block_first and first:
                    entered.set();self.assertTrue(release.wait(20),"fixture CLOSE source blocked too long")
                a,_,p,_=self.source(v);pair=OriginalCloseAccount(a,p)
                return modify_pair(pair,first) if modify_pair else pair
            finally:leave()
        def book(scope,*,query_date):
            enter(scope,"BOOK" if query_date==scope.trading_date else "BOOK_HIST")
            try:
                if query_date!=scope.trading_date:
                    from decimal import Decimal
                    from trader.compact_core_v4.recovery_sources import OriginalOrder,OriginalBook,order_rows_digest
                    h=v.get("history")
                    if not h or query_date!=h["scope"].trading_date:raise RecoverySourceUnavailable("no fixture historical original")
                    rows=(OriginalOrder(h["symbol"],"NASD","history-close-order","SELL",10,0,10,0,Decimal(0),"history-close-cancel"),)
                    return OriginalBook(scope.market,v["account"],query_date,v["clock"](),"kis_authenticated_order_book",
                        True,"history-original-page",1,True,True,True,True,True,rows,order_rows_digest(rows))
                original=self.source(v)[1]
                with lock:index=calls.count("BOOK")
                return modify_book(original,index) if modify_book else original
            finally:leave()
        c=IsolatedOwnedCloseController(driver=v["driver"],read_account=account,read_original=book,
            day_exit_symbols=frozenset({v["sold"]}),interval=.05,source_interval=5,stop_slice=.1)
        self.assertTrue(c.start());self.addCleanup(lambda:c.stop(timeout=10));self.addCleanup(release.set)
        competing=IsolatedOwnedCloseController(driver=v["driver"],read_account=account,read_original=book,
            day_exit_symbols=frozenset({v["sold"]}))
        self.assertFalse(competing.start())
        return c,calls,maximum,entered,release,account,book

    def preclose(self,v,c,calls):
        sleep(.16);self.assertEqual("ACTIVE_THREADS",v["driver"].health()["worker_state"])
        self.assertEqual("WAIT_OFFICIAL_CUTOFF",c.health()["state"]);self.assertEqual([],calls)
        v["set_clock"](v["cutoff"]+timedelta(seconds=2))

    def inject_both(self,v,controller):
        # Actual late original partial receipt, then full original cumulative
        # receipt. No manually invoked drain or fabricated zero custody.
        v["digests"]=v["inject"]((4,))
        self.wait(lambda:self.states(v)[0]==["APPLIED"],controller=controller)
        self.assertEqual((6,True),(self.zero_state(v)["holding"],self.zero_state(v)["uncertain"]))
        self.assertEqual(0,self.cash_journals(v))
        v["digests"]+=v["inject"]((10,))
        self.wait(lambda:self.states(v)[0]==["APPLIED","APPLIED"],controller=controller)
        self.assertEqual((0,True),(self.zero_state(v)["holding"],self.zero_state(v)["uncertain"]))
        self.assertEqual((["APPLIED","APPLIED"],[(10,v["price"]*10)]),self.states(v))

    def complete(self,v,*,restart=False,wait_repeat=False):
        d=v["driver"];requests=len(v["fake"].requests)
        c,calls,maximum,entered,release,account,book=self.launch(v,block_first=not v["blocked"])
        self.preclose(v,c,calls)
        if v["blocked"]:
            self.wait(lambda:c.health()["state"]=="CLOSE_STOP_PENDING",controller=c)
            self.assertEqual([],calls)
            self.inject_both(v,c)
            self.assertEqual([],calls);self.assertNotEqual("STOPPED",d.health()["worker_state"])
            v["release"].set()
        else:
            self.wait(lambda:entered.is_set(),controller=c)
            self.assertEqual("STOPPED",d.health()["worker_state"])
            self.assertTrue(entered.is_set());self.inject_both(v,c)
            self.assertEqual(1,maximum[0]);self.assertEqual(0,self.cash_journals(v))
            release.set()
        self.wait(lambda:d.health()["worker_state"]=="STOPPED",controller=c)
        target="REVIEW_REQUIRED" if v["unknown"] else "ISOLATED_FULL_CLOSE_COMPARISON_CLEAR"
        expected_cash="SELL_CASH_UNRESOLVED_RESERVATION" if v["unknown"] else "SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY"
        self.wait(lambda:not self.zero_state(v)["uncertain"] and c.health()["state"]==target
            and c.health()["cash_status"]==expected_cash,controller=c)
        self.assertEqual(0 if v["unknown"] else 1,self.cash_journals(v))
        self.assertEqual(requests,len(v["fake"].requests));self.assertEqual(1,maximum[0])
        self.assertEqual((["APPLIED","APPLIED"],[(10,v["price"]*10)]),self.states(v))
        old_counts=(calls.count("ACCOUNT"),calls.count("BOOK"))
        self.assertEqual(old_counts[0],old_counts[1])
        if wait_repeat:
            sleep(5.25)
            self.assertEqual(old_counts,(calls.count("ACCOUNT"),calls.count("BOOK")))
        snapshot=self.zero_state(v);cash=self.cash_state(v)
        self.assertEqual("STOPPED",c.stop(timeout=10))
        if restart:
            new=IsolatedOwnedCloseController(driver=d,read_account=account,read_original=book,day_exit_symbols=frozenset({v["sold"]}),
                interval=.05,source_interval=5,stop_slice=.1)
            self.assertTrue(new.start());self.addCleanup(lambda:new.stop(timeout=10))
            self.wait(lambda:new.health()["state"]==target,controller=new)
            self.assertEqual(snapshot,self.zero_state(v));self.assertEqual(cash,self.cash_state(v))
            self.assertEqual(0 if v["unknown"] else 1,self.cash_journals(v))
            self.assertEqual("STOPPED",new.stop(timeout=10))
        print("OWNED_AUTO_CLOSE_FIXED",dict(market=v["market"],normal=v["normal"],unknown=v["unknown"],load=self.n,
            old_boundary_blocked=v["blocked"],official_auto_stop=True,receipt_during_block=True,
            native_partial_full=2,zero_proved=True,cash_once=not v["unknown"],state=target,
            account_reads=old_counts[0],book_reads=old_counts[1],max_source_overlap=maximum[0]-1,
            repeat_read_zero=wait_repeat,restart_exact=restart,duplicates=0),flush=True)

    def test_kr_regular_known_auto(self):self.complete(self.setup_kr(False),restart=True,wait_repeat=True)
    def test_kr_regular_unknown_auto(self):self.complete(self.setup_kr(True))
    def test_us_early_known_auto(self):self.complete(self.setup_us(False),restart=True,wait_repeat=True)
    def test_us_normal_unknown_auto(self):self.complete(self.setup_us(True,normal=True))
    def test_kr_blocked_old_boundary_auto(self):self.complete(self.setup_kr(False,blocked=True))
    def test_us_blocked_old_boundary_auto(self):self.complete(self.setup_us(False,blocked=True,normal=True))

    def expiry(self,v):
        c,calls,maximum,entered,release,_,_=self.launch(v,block_first=True)
        self.preclose(v,c,calls);self.wait(lambda:entered.is_set(),controller=c)
        self.inject_both(v,c);old=self.cash_state(v)
        original=_CloseCashContext.current;checks=[]
        def expired(context,proof):
            checks.append(1)
            if len(checks)==3:v["set_clock"](v["clock"]()+timedelta(seconds=31))
            return original(context,proof)
        with patch.object(_CloseCashContext,"current",expired):
            release.set()
            self.wait(lambda:len(checks)>=3 and c.health()["cash_status"]=="SELL_CASH_ORIGINAL_EVIDENCE_UNPROVEN",controller=c)
            self.assertEqual(0,self.cash_journals(v));self.assertEqual(old,self.cash_state(v))
        self.wait(lambda:c.health()["state"]=="ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",controller=c)
        self.assertEqual(1,self.cash_journals(v));self.assertEqual(1,maximum[0])
        self.assertEqual("STOPPED",c.stop(timeout=10))
        print("OWNED_AUTO_CLOSE_CASH_EXPIRY",dict(market=v["market"],load=self.n,postwrite_rollback=True,
            old_cash_unchanged=True,fresh_once=True,duplicates=0),flush=True)

    def test_kr_cash_postwrite_expiry(self):self.expiry(self.setup_kr(False))
    def test_us_cash_postwrite_expiry(self):self.expiry(self.setup_us(False))

    def competing_cash(self,v):
        c,calls,maximum,entered,release,_,_=self.launch(v,block_first=True)
        self.preclose(v,c,calls);self.wait(lambda:entered.is_set(),controller=c);self.inject_both(v,c)
        old_cash=self.cash_state(v);d=v["driver"];r=d._coordinator.registry;old=d._bridge._supervisor.owner
        original=v["rt"]._sell_cash_refresh.refresh;seen=[]
        def change(**kw):
            if kw.get("_close_context") is not None:
                owner=WSOwner(old.scope,"close-competing-cash","close-competing-cash-generation",old.term+1)
                self.assertTrue(r.acquire_fresh(owner,phase=WSPhase.TRADE_PM,subscriber_enabled=True,native_network_allowed=True,
                    verified_owner=True,credential_fingerprint=d._coordinator.fingerprint))
                self.assertTrue(r.retire(owner,verified_disconnect=True,credential_fingerprint=d._coordinator.fingerprint));seen.append(1)
            return original(**kw)
        with patch.object(v["rt"]._sell_cash_refresh,"refresh",side_effect=change):
            release.set()
            self.wait(lambda:seen and c.health()["cash_status"]=="SELL_CASH_CLOSE_OWNER_UNPROVEN",controller=c)
        self.assertEqual([1],seen);self.assertEqual(old_cash,self.cash_state(v));self.assertEqual(0,self.cash_journals(v))
        self.assertEqual("STOPPED",c.stop(timeout=10));self.assertEqual(1,maximum[0])
        print("OWNED_AUTO_CLOSE_CASH_NEW_OWNER",dict(market=v["market"],load=self.n,newer_owner_denied=True,
            cash_unchanged=True,duplicates=0),flush=True)

    def test_kr_cash_competing_owner(self):self.competing_cash(self.setup_kr(False))
    def test_us_cash_competing_owner(self):self.competing_cash(self.setup_us(False))

    def stopped_source(self,v):
        c,calls,maximum,entered,release,account,book=self.launch(v,block_first=True)
        self.preclose(v,c,calls);self.wait(lambda:entered.is_set(),controller=c);self.inject_both(v,c)
        self.assertEqual("STOP_PENDING",c.stop(timeout=.05));self.assertEqual(1,maximum[0])
        new=IsolatedOwnedCloseController(driver=v["driver"],read_account=account,read_original=book,
            day_exit_symbols=frozenset({v["sold"]}),interval=.05,source_interval=5,stop_slice=.1)
        self.assertFalse(new.start())
        release.set();self.assertEqual("STOPPED",c.stop(timeout=10))
        self.assertTrue(new.start());self.addCleanup(lambda:new.stop(timeout=10))
        self.wait(lambda:new.health()["state"]=="ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",controller=new)
        self.assertEqual(1,self.cash_journals(v));self.assertEqual(1,maximum[0])
        self.assertEqual("STOPPED",new.stop(timeout=10))
        print("OWNED_AUTO_CLOSE_STOP_RESTART",dict(market=v["market"],load=self.n,blocked_stop_pending=True,
            competing_start0=True,actual_return_join=True,restart_clear_once=True,max_source_overlap=0,duplicates=0),flush=True)

    def test_kr_stop_during_source(self):self.stopped_source(self.setup_kr(False))
    def test_us_stop_during_source(self):self.stopped_source(self.setup_us(False))

    def invalid_source(self,v):
        def invalid(pair,first):
            # Coherent native balance but cash amount differs from its
            # retained paired source digest. Never infer cash from holdings.
            return replace(pair,broker=replace(pair.broker,spendable=pair.broker.spendable+1)) if first else pair
        def book(original,index):return replace(original,complete=False) if index==2 else original
        c,calls,maximum,entered,release,_,_=self.launch(v,block_first=True,modify_pair=invalid,modify_book=book)
        self.preclose(v,c,calls);self.wait(lambda:entered.is_set(),controller=c);self.inject_both(v,c)
        initial=self.zero_state(v);old_cash=self.cash_state(v);release.set()
        self.wait(lambda:c.health()["source_status"]=="BALANCE_SOURCE_UNVERIFIED",controller=c)
        self.assertEqual(initial,self.zero_state(v));self.assertEqual(old_cash,self.cash_state(v));self.assertEqual(0,self.cash_journals(v))
        v["set_clock"](v["clock"]()+timedelta(seconds=6))
        self.wait(lambda:c.health()["source_status"]=="CLOSE_ORIGINAL_SOURCE_UNPROVEN",controller=c)
        self.assertEqual(initial,self.zero_state(v));self.assertEqual(old_cash,self.cash_state(v));self.assertEqual(0,self.cash_journals(v))
        self.wait(lambda:c.health()["state"]=="ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",controller=c)
        self.assertEqual(1,self.cash_journals(v));self.assertEqual(1,maximum[0])
        self.assertEqual(3,calls.count("ACCOUNT"));self.assertEqual(3,calls.count("BOOK"))
        self.assertEqual("STOPPED",c.stop(timeout=10))
        print("OWNED_AUTO_CLOSE_INVALID_SOURCE",dict(market=v["market"],load=self.n,cash_pair_denied=True,
            incomplete_book_denied=True,original_restored_once=True,account_reads=3,book_reads=3,max_source_overlap=0,duplicates=0),flush=True)

    def test_kr_invalid_original_pair(self):self.invalid_source(self.setup_kr(False))
    def test_us_invalid_original_pair(self):self.invalid_source(self.setup_us(False))

    def historical(self,v,*,compete=False):
        # Today's original book remains unavailable. Exact prior-day
        # cancellation must still get its separate bounded boundary round.
        from trader.compact_core_v4.cancel_recovery import IsolatedCancelRecovery
        c,calls,maximum,entered,release,_,_=self.launch(v,block_first=True,modify_book=lambda b,i:replace(b,complete=False))
        self.preclose(v,c,calls);self.wait(lambda:entered.is_set(),controller=c)
        self.inject_both(v,c);g=v["g"];hist=v["history"];d=v["driver"];registry=d._coordinator.registry
        def reservation():
            with g.engine.connect() as db:return dict(db.execute(sa.select(g.reservations).where(
                g.reservations.c.attempt_id==hist["attempt"])).mappings().one())
        def proofs():
            with g.engine.connect() as db:return db.execute(sa.select(sa.func.count()).select_from(g.cancel_proofs).where(
                g.cancel_proofs.c.attempt_id==hist["attempt"])).scalar_one()
        self.assertFalse(reservation()["terminal"]);self.assertEqual(0,proofs())
        original=IsolatedCancelRecovery.apply;seen=[]
        def change(worker,**kw):
            if kw.get("_close_context") is not None and kw["attempt_id"]==hist["attempt"]:
                old=d._bridge._supervisor.owner
                new=WSOwner(old.scope,"competing-cancel-owner","competing-cancel-generation",old.term+1)
                self.assertTrue(registry.acquire_fresh(new,phase=WSPhase.TRADE_PM,subscriber_enabled=True,
                    native_network_allowed=True,verified_owner=True,credential_fingerprint=d._coordinator.fingerprint))
                self.assertTrue(registry.retire(new,verified_disconnect=True,credential_fingerprint=d._coordinator.fingerprint))
                status=original(worker,**kw);seen.append(status);return status
            return original(worker,**kw)
        if compete:
            with patch.object(IsolatedCancelRecovery,"apply",change):
                release.set();self.wait(lambda:seen,controller=c)
            self.assertEqual(["CANCEL_CLOSE_OWNER_UNPROVEN"],seen)
            self.assertFalse(reservation()["terminal"]);self.assertEqual(0,proofs())
        else:
            release.set();self.wait(lambda:reservation()["terminal"],controller=c)
            self.assertEqual(1,proofs());self.assertEqual(0,self.cash_journals(v))
            self.assertEqual("REVIEW_REQUIRED",c.health()["state"])
        self.assertIn("BOOK_HIST",calls);self.assertEqual(1,maximum[0]);self.assertEqual("STOPPED",c.stop(timeout=10))
        print("OWNED_AUTO_CLOSE_HISTORICAL",dict(load=self.n,compete=compete,today_failed=True,
            historical_original_called=True,terminal_proof=not compete,stale_owner_denied=compete,max_source_overlap=0,duplicates=0),flush=True)

    def test_us_historical_boundary_not_starved(self):self.historical(self.setup_us(False,history=True))
    def test_us_historical_boundary_competing_owner(self):self.historical(self.setup_us(False,history=True),compete=True)

    def review_fences(self,v):
        # First genuine closure, then already-current cash/no zero candidate
        # restart. The final review itself must still prove current source
        # and exact retired owner; cash refresh bypass is not authority.
        c,calls,maximum,entered,release,account,book=self.launch(v,block_first=True)
        self.preclose(v,c,calls);self.wait(lambda:entered.is_set(),controller=c)
        self.inject_both(v,c);release.set()
        self.wait(lambda:c.health()["state"]=="ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",controller=c)
        self.assertEqual("STOPPED",c.stop(timeout=10));snap=self.zero_state(v);cash=self.cash_state(v)
        def new():
            x=IsolatedOwnedCloseController(driver=v["driver"],read_account=account,read_original=book,
                day_exit_symbols=frozenset({v["sold"]}),interval=.05,source_interval=5,stop_slice=.1)
            self.addCleanup(lambda:x.stop(timeout=10));return x
        from trader.compact_core_v4 import close_review as reviewmod
        old_review=reviewmod._review;seen=[]
        def expired(*args,**kw):
            result=old_review(*args,**kw)
            if not seen:
                seen.append(1);v["set_clock"](v["clock"]()+timedelta(seconds=31))
            return result
        x=new()
        with patch.object(reviewmod,"_review",expired):
            self.assertTrue(x.start())
            self.wait(lambda:x.health()["source_status"]=="CLOSE_REVIEW_SOURCE_UNPROVEN",controller=x)
            self.assertNotEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",x.health()["state"])
        self.wait(lambda:x.health()["state"]=="ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",controller=x)
        self.assertEqual(snap,self.zero_state(v));self.assertEqual(cash,self.cash_state(v));self.assertEqual("STOPPED",x.stop(timeout=10))
        x=new();original=x._review_exact;seen=[]
        def superseded(context):
            if not seen:
                seen.append(1);fresh=v["rt"].poll_balance_source(read_balance=lambda scope:self.source(v)[0])
                self.assertEqual("BALANCE_SOURCE_VERIFIED",fresh.status)
            return original(context)
        with patch.object(x,"_review_exact",side_effect=superseded):
            self.assertTrue(x.start());self.wait(lambda:x.health()["source_status"]=="CLOSE_REVIEW_SOURCE_UNPROVEN",controller=x)
            self.assertNotEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",x.health()["state"])
        self.wait(lambda:x.health()["state"]=="ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",controller=x)
        self.assertEqual("STOPPED",x.stop(timeout=10))
        x=new();original=x._review_exact;seen=[];d=v["driver"];r=d._coordinator.registry;old=d._bridge._supervisor.owner
        def competitor(context):
            if not seen:
                seen.append(1);new_owner=WSOwner(old.scope,"competing-final-review","competing-final-review-generation",old.term+1)
                self.assertTrue(r.acquire_fresh(new_owner,phase=WSPhase.TRADE_PM,subscriber_enabled=True,native_network_allowed=True,
                    verified_owner=True,credential_fingerprint=d._coordinator.fingerprint))
                self.assertTrue(r.retire(new_owner,verified_disconnect=True,credential_fingerprint=d._coordinator.fingerprint))
            return original(context)
        with patch.object(x,"_review_exact",side_effect=competitor):
            self.assertTrue(x.start());self.wait(lambda:seen and x.health()["state"] in ("REVIEW_REQUIRED","CLOSE_OWNER_UNPROVEN"),controller=x)
            self.assertNotEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",x.health()["state"])
        self.assertEqual(snap,self.zero_state(v));self.assertEqual(cash,self.cash_state(v));self.assertEqual(1,self.cash_journals(v))
        self.assertEqual("STOPPED",x.stop(timeout=10))
        print("OWNED_AUTO_CLOSE_FINAL_REVIEW_FENCES",dict(market=v["market"],load=self.n,cash_already_current=True,
            delayed_review_denied=True,superseded_token_denied=True,newer_owner_denied=True,fresh_revalidation=True,duplicates=0),flush=True)

    def test_kr_final_review_exact_source(self):self.review_fences(self.setup_kr(False))
    def test_us_final_review_exact_source(self):self.review_fences(self.setup_us(False))

    def partial_attempt(self,v):
        c,calls,maximum,entered,release,_,_=self.launch(v,block_first=True)
        self.preclose(v,c,calls);self.wait(lambda:entered.is_set(),controller=c)
        # Actual lane lock keeps both newly arrived cumulative receipts
        # pending until the next one bounded page. This is fixture scheduling
        # only; each receipt uses the existing real native transactional drain.
        lane=v["driver"]._recovery._current;self.assertTrue(lane._lock.acquire(timeout=2));held=True
        rt=v["rt"].receipts;method="drain_sell" if v["market"]=="KR" else "drain"
        original=getattr(rt,method);allow_second=Event();self.addCleanup(allow_second.set)
        errors=[];g=v["g"];key=dict(market=v["market"],account=v["account"])
        def exact_partial():
            with g.engine.connect() as db:
                rows=dict(db.execute(sa.select(g.receipts.c.digest,g.receipts.c.state).where(
                    g.receipts.c.digest.in_(v["digests"]))).all())
            self.assertEqual({v["digests"][0]:"APPLIED",v["digests"][1]:"PENDING"},rows)
            self.assertEqual([(4,v["price"]*4)],self.states(v)[1])
        try:
            v["digests"]=v["inject"]()
            def drain(digest,**kw):
                if digest==v["digests"][1] and not allow_second.is_set():
                    with g.engine.begin() as db:
                        db.execute(sa.select(g.writer.c.term).where(g._where(g.writer,key)).with_for_update())
                        try:return original(digest,lock_timeout_ms=10)
                        except sa.exc.DBAPIError as exc:
                            errors.append(getattr(exc.orig,"pgcode",None) or getattr(exc.orig,"sqlstate",None));raise
                return original(digest,**kw)
            with patch.object(rt,method,side_effect=drain):
                lane._lock.release();held=False
                self.wait(lambda:errors and c.health()["receipt_applied"]>=1,controller=c)
                self.assertIn("55P03",errors)
                exact_partial()
                self.assertEqual(6,self.zero_state(v)["holding"])
                self.assertEqual(0,self.cash_journals(v));release.set()
                # First applied receipt is not discarded merely because the
                # second in the same attempt deferred. A new source round
                # must actually be triggered before allowing the full fill.
                self.wait(lambda:calls.count("ACCOUNT")>=2,seconds=22,controller=c)
                exact_partial()
                allow_second.set()
                self.wait(lambda:self.states(v)[0]==["APPLIED","APPLIED"],controller=c)
                self.wait(lambda:c.health()["state"]=="ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",seconds=22,controller=c)
        finally:
            if held:lane._lock.release()
            allow_second.set()
        self.assertEqual((["APPLIED","APPLIED"],[(10,v["price"]*10)]),self.states(v))
        self.assertEqual(1,self.cash_journals(v));self.assertEqual("STOPPED",c.stop(timeout=10))
        print("OWNED_AUTO_CLOSE_PARTIAL_ATTEMPT_DIRTY",dict(market=v["market"],load=self.n,actual55P03=True,
            first_applied_second_pending=True,source_rechecked_before_full=True,full_once=True,duplicates=0),flush=True)

    def test_kr_partial_attempt_marks_dirty(self):self.partial_attempt(self.setup_kr(False))
    def test_us_partial_attempt_marks_dirty(self):self.partial_attempt(self.setup_us(False))
