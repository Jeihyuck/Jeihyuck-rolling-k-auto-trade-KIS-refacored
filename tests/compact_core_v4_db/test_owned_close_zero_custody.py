"""Actual scoped zero-only CLOSE successor to exact baseline; no live broker."""
from dataclasses import replace
import copy
from datetime import timedelta
from hashlib import sha256
from time import monotonic
from unittest.mock import patch
import sqlalchemy as sa
from trader.settlement.core import canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence
from trader.compact_core_v4.settlement_inbox import _decode_sell_receipt,_digest

from trader.compact_core_v4.owned_close_zero_custody import refresh_owned_close_zero,_CloseZeroProof,_CloseSourceOwner
from trader.compact_core_v4.recovery_sources import balance_rows_digest,order_rows_digest
import test_owned_close_late_receipt_baseline as baseline


class CloseZeroCandidate(baseline.LateNativeCloseBaseline):
    def drain(self,v):
        rt=v["rt"]
        drain=rt.receipts.drain if v["market"]=="US" else rt.receipts.drain_sell
        self.assertEqual(["APPLIED","APPLIED"],[drain(d) for d in v["digests"]])
        self.assertEqual((["APPLIED","APPLIED"],[(10,v["price"]*10)]),self.states(v))
        v["set_clock"](v["cutoff"]+timedelta(seconds=3))

    def positive(self,v):
        g=v["g"];c=g.custody
        with g.engine.connect() as db:
            return [dict(r) for r in db.execute(sa.select(c).where(c.c.market==v["market"],c.c.account==v["account"],
                c.c.holding>0).order_by(c.c.symbol)).mappings()]
    def state(self,v):
        g=v["g"];c=g.custody
        with g.engine.connect() as db:
            return dict(db.execute(sa.select(c).where(c.c.market==v["market"],c.c.account==v["account"],
                c.c.symbol==v["sold"])).mappings().one())

    def run_close(self,v,*,change_account=lambda a:a,change_book=lambda b:b):
        counts=[0,0]
        def read_balance(scope):
            self.assertEqual(v["scope"],scope);counts[0]+=1
            return change_account(self.source(v)[0])
        def read_original(scope):
            self.assertEqual(v["scope"],scope);counts[1]+=1
            return change_book(self.source(v)[1])
        result=refresh_owned_close_zero(v["driver"],read_balance=read_balance,read_original=read_original)
        return result,counts

    def check_close(self,v):
        rt=v["rt"];scope=v["scope"];g=v["g"];buy=v["buy"]
        expected=frozenset(v["symbols"]);exits=frozenset({v["sold"]})
        self.assertEqual("STOPPED",v["driver"].health()["worker_state"])
        self.assertEqual((["PENDING","PENDING"],[]),self.states(v))
        dispatch=len(v["fake"].requests);self.drain(v)
        prior=self.state(v);positive=self.positive(v);self.assertEqual((0,0,True),(prior["holding"],prior["orderable"],prior["uncertain"]))
        started=monotonic();out,counts=self.run_close(v);zero_elapsed_ms=(monotonic()-started)*1000
        self.assertEqual([1,1],counts)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",out.source_status)
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",dict(out.outcomes)[v["sold"]],(out,self.state(v)))
        final=self.state(v)
        self.assertEqual((0,0,False,prior["revision"]+1),(final["holding"],final["orderable"],final["uncertain"],final["revision"]))
        self.assertEqual(out.source_token,final["account_source_proof"]["source_token"])
        self.assertEqual(positive,self.positive(v))
        self.assertEqual(1,len([s for s,_ in out.snapshots if s==v["sold"]]))
        # Repeated terminal zero no longer launches a source; positive
        # holdings retain their independent existing refresh path.
        again,again_counts=self.run_close(v)
        self.assertEqual([0,0],again_counts)
        self.assertEqual(final,self.state(v))
        self.assertEqual("CLOSE_NO_ZERO_CANDIDATES",again.source_status)
        with g.engine.connect() as db:
            cash=db.execute(sa.select(buy.cash).where(buy.cash.c.market==scope.market,buy.cash.c.account==v["account"])).mappings().one()
        v["set_clock"](v["cutoff"]+timedelta(seconds=4))
        account,book,broker,orders=self.source(v)
        cash_status=rt.refresh_sell_cash(v["proof"](scope,cash["snapshot_id"],"close-zero-cash",cash["revision"],1,orders,broker))
        review=rt.review_close(expected_holdings=expected,day_exit_symbols=exits,broker_snapshot=broker,original_orders=orders)
        self.assertEqual("SELL_CASH_UNRESOLVED_RESERVATION" if v["unknown"] else "SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",cash_status)
        self.assertEqual("REVIEW_REQUIRED" if v["unknown"] else "ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",review.state)
        self.assertEqual(dispatch,len(v["fake"].requests))
        self.assertEqual((["APPLIED","APPLIED"],[(10,v["price"]*10)]),self.states(v))
        print("OWNED_CLOSE_ZERO",dict(market=v["market"],load=self.n,unknown=v["unknown"],
            prior_uncertain=True,close_zero_verified=True,source_account_reads=1,source_book_reads=1,revision_once=True,
            repeat_zero_writes=0,final=review.state,duplicates=0,zero_elapsed_ms=zero_elapsed_ms),flush=True)

    def negatives(self,v):
        self.drain(v);prior=self.state(v);g=v["g"];rt=v["rt"];symbol=v["sold"]
        base=v["cutoff"]+timedelta(seconds=3)
        def tick():v["set_clock"](v["clock"]()+timedelta(seconds=6))
        v["set_clock"](v["cutoff"]-timedelta(seconds=1))
        x,counts=self.run_close(v);self.assertEqual(("CLOSE_WINDOW_UNPROVEN",[0,0]),(x.source_status,counts))
        v["set_clock"](base)
        def denied(change_account=lambda a:a,change_book=lambda b:b):
            result,counts=self.run_close(v,change_account=change_account,change_book=change_book)
            self.assertEqual([1,1],counts)
            self.assertNotEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",dict(result.outcomes).get(symbol))
            self.assertEqual(prior,self.state(v));tick()
        def missing(a):
            rows=tuple(r for r in a.rows if r.symbol!=symbol)
            return replace(a,rows=rows,rows_sha256=balance_rows_digest(rows))
        def mismatch(a):
            rows=tuple(replace(r,holding=1,orderable=1) if r.symbol==symbol else r for r in a.rows)
            return replace(a,rows=rows,rows_sha256=balance_rows_digest(rows))
        denied(change_account=missing)
        denied(change_account=mismatch)
        denied(change_account=lambda a:replace(a,complete=False))
        denied(change_book=lambda b:replace(b,complete=False))
        denied(change_book=lambda b:replace(b,account_scope="f"*64))
        def book_mismatch(b):
            rows=tuple(replace(r,notional=r.notional+1) for r in b.rows)
            return replace(b,rows=rows,rows_sha256=order_rows_digest(rows))
        denied(change_book=book_mismatch)
        def book_fault(_):raise RuntimeError('fixture original-book unavailable')
        denied(change_book=book_fault)
        # Wrong current cycle cannot inherit a terminal order's proof.
        b=g.binding
        with g.engine.begin() as db:
            row=dict(db.execute(sa.select(b).where(b.c.market==v['market'],b.c.account==v['account'],b.c.symbol==symbol,b.c.epoch==v['scope'].epoch)).mappings().one())
            db.execute(b.update().where(b.c.market==v['market'],b.c.account==v['account'],b.c.symbol==symbol,b.c.epoch==v['scope'].epoch).values(lifecycle='close-wrong-cycle'))
        try:denied()
        finally:
            with g.engine.begin() as db:db.execute(b.update().where(b.c.market==v['market'],b.c.account==v['account'],b.c.symbol==symbol,b.c.epoch==v['scope'].epoch).values(lifecycle=row['lifecycle']))
        # Actual missing ACK and source scope/identity not interpreted as a
        # cancellation or clearing authorization; restore only fixture row.
        with g.engine.begin() as db:
            ack=dict(db.execute(sa.select(g.ack_bindings).where(g.ack_bindings.c.attempt_id==v["attempt"])).mappings().one())
            db.execute(g.ack_bindings.delete().where(g.ack_bindings.c.attempt_id==v["attempt"]))
        try:denied()
        finally:
            with g.engine.begin() as db:db.execute(g.ack_bindings.insert().values(**ack))
        # Actual orphan APPLIED receipt for same physical symbol must not
        # disappear from the reservation-based book comparison.
        with g.engine.begin() as db:
            orphan=dict(db.execute(sa.select(g.receipts).where(g.receipts.c.digest==v["digests"][0])).mappings().one())
            orphan.update(digest=sha256(b"actual-close-orphan").hexdigest(),attempt_id="close-orphan")
            db.execute(g.receipts.insert().values(**orphan))
        try:denied()
        finally:
            with g.engine.begin() as db:db.execute(g.receipts.delete().where(g.receipts.c.digest==orphan["digest"]))
        # A filled attempt with action target still open is not a terminal
        # position/cycle proof. Actual DB action fields corrupted then restored.
        with g.engine.begin() as db:
            action=dict(db.execute(sa.select(g.actions).where(g.actions.c.action_key==
                sa.select(g.reservations.c.action_key).where(g.reservations.c.attempt_id==v["attempt"]).scalar_subquery())).mappings().one())
            db.execute(g.actions.update().where(g.actions.c.action_key==action["action_key"]).values(
                action_state="PARTIALLY_SATISFIED",target_qty=action["target_qty"]+1,remaining_target_qty=1))
        try:denied()
        finally:
            with g.engine.begin() as db:db.execute(g.actions.update().where(g.actions.c.action_key==action["action_key"]).values(
                action_state=action["action_state"],target_qty=action["target_qty"],remaining_target_qty=action["remaining_target_qty"]))
        # Orphan physical-process metadata alone is a real guard, not an
        # inactive lease. Inject after one successful original source.
        poll=g.balance_poll_state;original_refresh=rt._custody_refresh.refresh
        def residual_process(**kw):
            if kw.get("_close_zero") is not None:
                with g.engine.begin() as db:db.execute(poll.update().where(poll.c.market==v["market"],poll.c.account==v["account"])
                    .values(physical_process_owner={"orphan":"unknown"}))
            return original_refresh(**kw)
        try:
            with patch.object(rt._custody_refresh,"refresh",side_effect=residual_process):denied()
        finally:
            with g.engine.begin() as db:db.execute(poll.update().where(poll.c.market==v["market"],poll.c.account==v["account"])
                .values(physical_process_owner=None))
        # Actual post-return retired-owner SQL exception rolls back and
        # exact CLOSE cleanup retains old source and retry horizon.
        def poll_state():
            with g.engine.connect() as db:return dict(db.execute(sa.select(poll).where(poll.c.market==v["market"],poll.c.account==v["account"])).mappings().one())
        saved=poll_state();owner_locked=_CloseSourceOwner.locked;attempts=[]
        def broken(owner,conn,**kw):
            attempts.append(1)
            if len(attempts)==2:conn.execute(sa.text("SELECT 1/0"))
            return owner_locked(owner,conn,**kw)
        with patch.object(_CloseSourceOwner,"locked",broken):
            result,counts=self.run_close(v)
        self.assertEqual([1,1],counts);self.assertEqual(2,len(attempts))
        self.assertEqual("BALANCE_SOURCE_COMPLETION_UNPROVEN",result.source_status)
        self.assertEqual(saved,poll_state());self.assertEqual(prior,self.state(v));tick()
        # Expiry after actual source UPDATE rolls back previous generation;
        # only its returned physical token retires in the second transaction.
        saved=poll_state();owner_current=_CloseSourceOwner.current
        def source_expired(owner,account):
            v["set_clock"](v["clock"]()+timedelta(seconds=31))
            return owner_current(owner,account)
        with patch.object(_CloseSourceOwner,"current",source_expired):
            result,counts=self.run_close(v)
        self.assertEqual([1,1],counts);self.assertEqual("BALANCE_SOURCE_COMPLETION_UNPROVEN",result.source_status)
        self.assertEqual(saved,poll_state());self.assertEqual(prior,self.state(v));tick()
        saved=poll_state()
        with patch.object(_CloseSourceOwner,"current",side_effect=RuntimeError("fixture final owner clock failure")):
            result,counts=self.run_close(v)
        self.assertEqual([1,1],counts);self.assertEqual("BALANCE_SOURCE_COMPLETION_UNPROVEN",result.source_status)
        self.assertEqual(saved,poll_state());self.assertEqual(prior,self.state(v));tick()
        # Same-clock newer complete source invalidates earlier captured token.
        old=rt._custody_refresh.refresh
        def superseded(**kw):
            if kw.get("_close_zero") is not None:
                newer=rt.poll_balance_source(read_balance=lambda scope:self.source(v)[0])
                self.assertEqual("BALANCE_SOURCE_VERIFIED",newer.status)
            return old(**kw)
        with patch.object(rt._custody_refresh,"refresh",side_effect=superseded):denied()
        # Force the actual third current() check after UPDATE to cross expiry;
        # no source/mutation bypass. Entire zero write must roll back.
        old_current=_CloseZeroProof.current;calls=[]
        def late(proof):
            calls.append(1)
            if len(calls)==3:v["set_clock"](v["clock"]()+timedelta(seconds=31))
            return old_current(proof)
        with patch.object(_CloseZeroProof,"current",late):denied()
        self.assertEqual(3,len(calls))
        result,counts=self.run_close(v)
        self.assertEqual([1,1],counts);self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",dict(result.outcomes)[symbol])
        self.assertEqual((False,prior["revision"]+1),(self.state(v)["uncertain"],self.state(v)["revision"]))
        self.assertEqual((["APPLIED","APPLIED"],[(10,v["price"]*10)]),self.states(v))
        print("OWNED_CLOSE_ZERO_NEGATIVES",dict(market=v["market"],load=self.n,denied=17,late_rollback=True,
            source_superseded=True,source_sql_rollback=True,source_expiry_rollback=True,source_runtime_rollback=True,fresh_once=True,duplicates=0),flush=True)

    def test_us_negative_original_and_stale(self):self.negatives(self.own_us(False))
    def test_kr_negative_original_and_stale(self):self.negatives(self.own_kr(False))

    def superseded_owner(self,v):
        from trader.compact_core_v4.ws_owner import WSOwner,WSPhase
        self.drain(v);prior=self.state(v);d=v["driver"];c=d._coordinator;r=c.registry
        old=d._bridge._supervisor.owner
        new=WSOwner(old.scope,"close-competing-owner","close-competing-generation",old.term+1)
        self.assertTrue(r.acquire_fresh(new,phase=WSPhase.TRADE_PM,subscriber_enabled=True,
            native_network_allowed=True,verified_owner=True,credential_fingerprint=c.fingerprint))
        try:
            out,counts=self.run_close(v)
            self.assertEqual(("CLOSE_OWNER_UNPROVEN",[0,0]),(out.source_status,counts))
        finally:self.assertTrue(r.retire(new,verified_disconnect=True,credential_fingerprint=c.fingerprint))
        out,counts=self.run_close(v)
        self.assertEqual(("CLOSE_OWNER_UNPROVEN",[0,0]),(out.source_status,counts))
        self.assertEqual(prior,self.state(v))
        print("OWNED_CLOSE_ZERO_NEWER_OWNER",dict(market=v["market"],load=self.n,active0=True,retired_newer0=True,zero_unchanged=True),flush=True)

    def test_kr_retired_old_owner_cannot_read(self):self.superseded_owner(self.own_kr(False))
    def test_us_retired_old_owner_cannot_read(self):self.superseded_owner(self.own_us(False))

    def owner_during_read(self,v):
        from trader.compact_core_v4.ws_owner import WSOwner,WSPhase
        self.drain(v);prior=self.state(v);positive=self.positive(v);d=v["driver"];c=d._coordinator;r=c.registry;g=v["g"]
        old=d._bridge._supervisor.owner;new=WSOwner(old.scope,"close-read-competing","close-read-generation",old.term+1)
        poll=g.balance_poll_state
        def state():
            with g.engine.connect() as db:return dict(db.execute(sa.select(poll).where(poll.c.market==v["market"],poll.c.account==v["account"])).mappings().one())
        old_source=state()
        def change(a):
            self.assertTrue(r.acquire_fresh(new,phase=WSPhase.TRADE_PM,subscriber_enabled=True,native_network_allowed=True,
                verified_owner=True,credential_fingerprint=c.fingerprint))
            self.assertTrue(r.retire(new,verified_disconnect=True,credential_fingerprint=c.fingerprint))
            return a
        result,counts=self.run_close(v,change_account=change)
        self.assertEqual([1,1],counts);self.assertEqual("BALANCE_CLOSE_OWNER_UNPROVEN",result.source_status)
        self.assertEqual(old_source,state());self.assertEqual(prior,self.state(v));self.assertEqual(positive,self.positive(v))
        print("OWNED_CLOSE_ZERO_OWNER_DURING_READ",dict(market=v["market"],load=self.n,source_unchanged=True,
            positive_unchanged=True,zero_unchanged=True,returned_token_retired=True,duplicates=0),flush=True)

    def test_kr_owner_during_original_read(self):
        # This extra case isolates the retired-owner race from the unrelated
        # concurrent pre-CLOSE KR HOLD diagnostics. The exact detached baseline
        # plus primary candidate lifecycle tests retain concurrent inputs.
        # Each actual pre-CLOSE original native quote still requires canonical
        # confirmation within the same unchanged fixture 10-second limit.
        original=baseline.kr.OwnedKRDriver.push
        def one_at_a_time(h,symbol,mark,**kw):
            original(h,symbol,mark,**kw)
            if hasattr(h,"driver"):
                h.until(lambda:h.driver.health()["protection"].get(symbol,{}).get("count",0)>=1)
        with patch.object(baseline.kr.OwnedKRDriver,"push",one_at_a_time):
            v=self.own_kr(False)
        self.owner_during_read(v)
    def test_us_owner_during_original_read(self):self.owner_during_read(self.own_us(False))

    def test_us_coherent_foreign_full_receipt_denied(self):
        # Exact detached predecessor accepted this coherent but wrong-scope
        # native receipt despite owning the independent correct S10 ledger.
        v=self.own_us(False);self.drain(v);g=v["g"];initial=self.state(v)
        old_digest=v["digests"][-1]
        with g.engine.begin() as db:
            rec=dict(db.execute(sa.select(g.receipts).where(g.receipts.c.digest==old_digest)).mappings().one())
            body,ident,obs,attempt,physical=_decode_sell_receipt(rec,old_digest)
            self.assertEqual(10,obs.cumulative_qty);oldkey=canonical_settlement_key(obs);oldeid=_evidence_id(obs)
            app=dict(db.execute(sa.select(applications).where(applications.c.settlement_key==oldkey)).mappings().one())
            ev=dict(db.execute(sa.select(evidence).where(evidence.c.evidence_id==oldeid)).mappings().one())
            remote=replace(obs,account_scope="f"*64)
            newkey=canonical_settlement_key(remote);neweid=_evidence_id(remote);self.assertNotEqual(oldkey,newkey)
            body=copy.deepcopy(body);body["observation"]["account_scope"]=remote.account_scope
            app.update(settlement_key=newkey,account_scope=remote.account_scope,last_evidence_id=neweid)
            ev.update(evidence_id=neweid,settlement_key=newkey,account_scope=remote.account_scope)
            db.execute(applications.insert().values(**app));db.execute(evidence.insert().values(**ev))
            db.execute(g.receipts.delete().where(g.receipts.c.digest==old_digest))
            altered=dict(rec,digest=_digest(body),body=body);db.execute(g.receipts.insert().values(**altered))
        try:
            result,counts=self.run_close(v)
            self.assertEqual([1,1],counts);self.assertEqual("CLOSE_ZERO_PROOF_UNPROVEN",dict(result.outcomes)[v["sold"]])
            self.assertEqual(initial,self.state(v))
        finally:
            with g.engine.begin() as db:
                db.execute(g.receipts.delete().where(g.receipts.c.digest==altered["digest"]))
                db.execute(g.receipts.insert().values(**rec))
                db.execute(evidence.delete().where(evidence.c.evidence_id==neweid))
                db.execute(applications.delete().where(applications.c.settlement_key==newkey))
        restored,counts=self.run_close(v)
        self.assertEqual([1,1],counts)
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",dict(restored.outcomes)[v["sold"]])
        self.assertEqual((False,initial["revision"]+1),(self.state(v)["uncertain"],self.state(v)["revision"]))
        self.assertEqual((["APPLIED","APPLIED"],[(10,v["price"]*10)]),self.states(v))
        print("CLOSE_FOREIGN_FULL_RECEIPT_FIXED",dict(load=self.n,zero_changed_on_foreign=False,
            foreign_economic_id=True,exact_restored_once=True,duplicates=0),flush=True)

    def test_us_noncanonical_env_and_stored_evidence_denied(self):
        v=self.own_us(False);self.drain(v);g=v["g"];initial=self.state(v)
        old_digest=v["digests"][-1]
        with g.engine.begin() as db:
            rec=dict(db.execute(sa.select(g.receipts).where(g.receipts.c.digest==old_digest)).mappings().one())
            body,ident,obs,attempt,physical=_decode_sell_receipt(rec,old_digest)
            oldkey=canonical_settlement_key(obs);oldeid=_evidence_id(obs)
            app=dict(db.execute(sa.select(applications).where(applications.c.settlement_key==oldkey)).mappings().one())
            ev=dict(db.execute(sa.select(evidence).where(evidence.c.evidence_id==oldeid)).mappings().one())
            remote=replace(obs,env="PRACTICE");newkey=canonical_settlement_key(remote);neweid=_evidence_id(remote)
            self.assertNotEqual(oldkey,newkey)
            body=copy.deepcopy(body);body["observation"]["env"]=remote.env;body["identity"]["env"]=remote.env
            foreign_app=dict(app,settlement_key=newkey,env=remote.env,last_evidence_id=neweid)
            foreign_ev=dict(ev,evidence_id=neweid,settlement_key=newkey,env=remote.env)
            db.execute(applications.insert().values(**foreign_app));db.execute(evidence.insert().values(**foreign_ev))
            db.execute(g.receipts.delete().where(g.receipts.c.digest==old_digest))
            altered=dict(rec,digest=_digest(body),body=body);db.execute(g.receipts.insert().values(**altered))
            self.assertEqual(ident.action_key,_decode_sell_receipt(altered,altered["digest"])[1].action_key)
        def denied():
            result,counts=self.run_close(v)
            self.assertEqual([1,1],counts);self.assertEqual("CLOSE_ZERO_PROOF_UNPROVEN",dict(result.outcomes)[v["sold"]])
            self.assertEqual(initial,self.state(v))
        try:denied()
        finally:
            with g.engine.begin() as db:
                db.execute(g.receipts.delete().where(g.receipts.c.digest==altered["digest"]))
                db.execute(g.receipts.insert().values(**rec))
                db.execute(evidence.delete().where(evidence.c.evidence_id==neweid))
                db.execute(applications.delete().where(applications.c.settlement_key==newkey))
        # Every field of the US durable evidence proof must bind the exact
        # receipt rather than treating an already-computed ID as self-proving.
        for field,value in (("evidence_digest","incoherent-stored-digest"),
                ("execution_price",ev["execution_price"]+1),("execution_qty",1)):
            with g.engine.begin() as db:db.execute(evidence.update().where(evidence.c.evidence_id==oldeid).values(**{field:value}))
            try:denied()
            finally:
                with g.engine.begin() as db:db.execute(evidence.update().where(evidence.c.evidence_id==oldeid).values(**{field:ev[field]}))
        result,counts=self.run_close(v)
        self.assertEqual([1,1],counts);self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",dict(result.outcomes)[v["sold"]])
        self.assertEqual((False,initial["revision"]+1),(self.state(v)["uncertain"],self.state(v)["revision"]))
        self.assertEqual((["APPLIED","APPLIED"],[(10,v["price"]*10)]),self.states(v))
        print("CLOSE_EXTRA_RECEIPT_LINEAGE_FIXED",dict(load=self.n,noncanonical_env_denied=True,
            exact_evidence_fields_denied=3,same_action_key=True,exact_restored_once=True,duplicates=0),flush=True)
