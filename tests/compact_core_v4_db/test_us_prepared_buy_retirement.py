"""Exact isolated prepared BUY no-send recovery, not broker cancellation."""
from datetime import timedelta
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.buy_cash_gate import _micros
from trader.compact_core_v4.entry_risk_refresh import EntryRiskRefreshProof,IsolatedEntryRiskRefresh
from tests.compact_core_v4.test_us_entry_advisory import build
import test_us_prepared_protection_gate as coverage


class PreparedRetirement(unittest.TestCase):
    start=coverage.PreparedCoverage.start
    claim=coverage.PreparedCoverage.claim
    reserve=coverage.PreparedCoverage.reserve
    arm=coverage.PreparedCoverage.arm

    def initial(self,n=5):
        c=self.start(n);claim=self.claim();c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        return c,claim

    def reconnect(self,c):
        from trader.compact_core_v4.ws_owner import WSOwner,WSPhase
        from trader.compact_core_v4.native_ws_ingress import NativeWSIngress,NativeSubscription
        import test_isolated_ws_supervisor as wire
        prior=c.proof_owner
        self.assertTrue(c.proof_gate.retire(prior,verified_disconnect=True))
        owner=WSOwner(c.us,"replacement-fixture-"+str(prior.term+1),"generation-"+str(prior.term+1),prior.term+1)
        self.assertTrue(c.proof_gate.acquire(owner,phase=WSPhase.TRADE_PM,subscriber_enabled=True,
            native_network_allowed=True,verified_owner=True))
        subs=tuple(NativeSubscription(s,"NASDAQ") for s in sorted(set(c.held)|set(c.runtime._workset.entry_candidates)))
        ingress=NativeWSIngress(c.proof_gate,owner,subs)
        for sub in subs:
            key=sub.key("US")
            self.assertTrue(ingress.record_sent(owner,*key))
            self.assertEqual("ACK",ingress.ingest(owner,wire.ack(key),received_at=c.now).status)
        self.assertTrue(c.runtime._native_quote_fence.bind(c.proof_gate,owner))
        c.proof_owner=owner;c.proof_ingress=ingress

    def new_claim(self,c,*,change_generation=True,change_qty=False,n=39,attempt="b",same_quote=False,eight=False):
        c.now+=timedelta(seconds=6)
        p,_=self.arm_new(c);self.assertIsNone(p)
        c.restart(c.holdings(),c.expected)
        if change_generation:self.reconnect(c)
        item,q,now,_=build(c.us,n,symbol=c.symbol)
        c.now=now
        if same_quote:q=c.quote
        c.quote=q
        c.policy=c.policy|dict(snapshot_at=now,projected_risk=c.policy["projected_risk"]|dict(snapshot_at=now.isoformat()),
            original_qty=3 if change_qty else 2)
        c.inputs.update(attempt_id=attempt,client_order_key=attempt,qty=3 if change_qty else 2,limit_price=q.ask)
        c.prove_current_protection()
        batch=[(item.bar,item.window)]
        if eight:
            for sym in sorted(c.runtime._workset.entry_candidates-{c.symbol}):
                other,_,_,_=build(c.us,n,symbol=sym);batch.append((other.bar,other.window))
            self.assertEqual(8,len(batch))
        self.assertEqual(("QUEUED",)*len(batch),c.runtime.offer_bars(tuple(batch)))
        claim=c.runtime.claim_next(Lane.ENTRY,term=1).claim
        self.assertIsNotNone(claim);self.assertEqual(c.symbol,claim.item.event.symbol)
        return claim

    def refresh_risk(self,c):
        reason,_,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=c.symbol,style=c.inputs["style"],
            now=c.now,final_qty=c.inputs["qty"],**c.policy)
        self.assertEqual("US_NATIVE_POLICY_ADVISORY_ALLOWED",reason)
        with c.engine.connect() as db:
            old=db.execute(sa.select(c.buy.slot_budget.c.digest).where(c.buy.slot_budget.c.market=="US")).scalar_one()
            cash=db.execute(sa.select(c.buy.cash).where(c.buy.cash.c.market=="US")).mappings().one()
            custody=tuple(sorted(tuple(x) for x in db.execute(sa.select(c.g.custody.c.symbol,c.g.custody.c.snapshot_id,c.g.custody.c.revision)
                .where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account)).all()))
        proof=EntryRiskRefreshProof(old,admission,1,cash["snapshot_id"],cash["revision"],c.holdings(),custody,(),True,"fixture-current-risk")
        return IsolatedEntryRiskRefresh(c.buy).refresh(proof)

    def refresh_after_retirement(self,c):
        c.now+=timedelta(seconds=1)
        # Genuinely later complete native projection; the existing refresh
        # verifies exact cash/custody/holdings, not a rewritten old timestamp.
        c.policy=c.policy|dict(snapshot_at=c.now,projected_risk=c.policy["projected_risk"]|dict(snapshot_at=c.now.isoformat()))
        c.inputs["quote"]=c.native_quote(c.symbol,c.quote.last,bid=c.quote.bid,ask=c.quote.ask)
        return self.refresh_risk(c)

    def arm_new(self,c):
        reason,_,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=c.symbol,style=c.inputs["style"],
            now=c.now,final_qty=c.inputs["qty"],**c.policy)
        self.assertEqual("US_NATIVE_POLICY_ADVISORY_ALLOWED",reason)
        with c.engine.connect() as db:
            custody=tuple(sorted(tuple(x) for x in db.execute(sa.select(c.g.custody.c.symbol,c.g.custody.c.snapshot_id,c.g.custody.c.revision,
                c.g.custody.c.holding,c.g.custody.c.orderable).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account)).all()))
            rev=db.execute(sa.select(c.buy.cash.c.revision).where(c.buy.cash.c.market=="US")).scalar_one()
        risk=BuyRiskPreIOProof(admission,rev,c.holdings(),custody,c.inputs["qty"],_micros(c.inputs["limit_price"],"USD"),
            True,"fixture-final-risk",timedelta(seconds=15))
        checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=risk)
        permit=c.runtime.arm_buy(identity=c.inputs["identity"],symbol=c.symbol,attempt_id=c.inputs["attempt_id"],writer_term=1,
            custody_snapshot_id="snap",cash_snapshot_id=c.inputs["cash_snapshot_id"],prep_policy=c.policy,entry_style=c.inputs["style"],**checks)
        return permit,checks

    def test_fresh_new_generation_recovers_exact_never_armed(self):
        c,old=self.initial()
        claim=self.new_claim(c)
        self.assertNotEqual(old.identity,claim.identity)
        self.assertEqual("RISK_REFRESH_OUTSTANDING_RESERVATION",self.refresh_risk(c))
        self.assertEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim))
        self.assert_retired(c,"a")
        self.assertEqual("RISK_REFRESH_POST_RETIREMENT_SNAPSHOT_REQUIRED",self.refresh_risk(c))
        self.assertEqual("RISK_REFRESHED_NO_ORDER_AUTHORITY",self.refresh_after_retirement(c))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        p,checks=self.arm_new(c);self.assertIsNotNone(p)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual(["b"],fake.requests)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",c.runtime.dispatch_buy_fake(p,fake,**checks))

    def assert_retired(self,c,aid):
        with c.engine.connect() as db:
            r=db.execute(sa.select(c.buy.reserved).where(c.buy.reserved.c.attempt_id==aid)).mappings().one()
            t=db.execute(sa.select(c.g.attempts).where(c.g.attempts.c.attempt_id==aid)).mappings().one()
            audit=db.execute(sa.select(c.g.local_no_send).where(c.g.local_no_send.c.attempt_id==aid)).mappings().one()
            self.assertTrue(r["terminal"]);self.assertEqual((0,0),(r["filled_qty"],r["filled_cost_micros"]))
            self.assertEqual(("ABANDONED_PRE_SUBMIT",True,None),(t["attempt_state"],t["authoritative"],t["cumulative_filled_qty"]))
            self.assertEqual((False,False),(audit["broker_submit"],audit["order_http_attempted"]))
            self.assertEqual(r["reserved_micros"],audit["us_buy_no_send_proof"]["reserved_micros"])
            self.assertEqual(aid,audit["us_buy_no_send_proof"]["slot"]["attempt_id"])
            self.assertIsNone(db.execute(sa.select(c.buy.slot_claims.c.attempt_id).where(c.buy.slot_claims.c.attempt_id==aid)).scalar_one_or_none())
            self.assertIsNone(db.execute(sa.select(c.g.dispatch_journal.c.attempt_id).where(c.g.dispatch_journal.c.attempt_id==aid)).scalar_one_or_none())

    def assert_not_retired(self,c,aid="a"):
        with c.engine.connect() as db:
            r=db.execute(sa.select(c.buy.reserved).where(c.buy.reserved.c.attempt_id==aid)).mappings().one()
            self.assertFalse(r["terminal"])
            self.assertIsNotNone(db.execute(sa.select(c.buy.slot_claims.c.attempt_id).where(c.buy.slot_claims.c.attempt_id==aid)).scalar_one_or_none())
            self.assertIsNone(db.execute(sa.select(c.g.local_no_send.c.attempt_id).where(c.g.local_no_send.c.attempt_id==aid)).scalar_one_or_none())

    def test_repeat_second_exact_created_attempt_can_recover(self):
        c,_=self.initial()
        claim=self.new_claim(c)
        self.assertEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_retired(c,"a")
        self.assertEqual("RISK_REFRESHED_NO_ORDER_AUTHORITY",self.refresh_after_retirement(c))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        claim=self.new_claim(c,n=40,attempt="c")
        self.assertEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_retired(c,"b")
        self.assertEqual("RISK_REFRESHED_NO_ORDER_AUTHORITY",self.refresh_after_retirement(c))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        p,checks=self.arm_new(c);self.assertIsNotNone(p)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(p,fake,**checks));self.assertEqual(["c"],fake.requests)
        self.assertEqual(1,c.count(c.buy.slot_claims));self.assertEqual(2,c.count(c.g.local_no_send))
        self.assert_retired(c,"a");self.assert_retired(c,"b")

    def test_same_generation_changed_executable_geometry_can_recover(self):
        c,_=self.initial()
        claim=self.new_claim(c,change_generation=False)
        self.assertEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim))
        self.assert_retired(c,"a")
        with c.engine.connect() as db:
            audit=db.execute(sa.select(c.g.local_no_send.c.us_buy_no_send_proof)).scalar_one()
        self.assertEqual("GEOMETRY",audit["change"])

    def test_time_only_cannot_retire_same_generation_and_price(self):
        c,_=self.initial()
        claim=self.new_claim(c,change_generation=False,same_quote=True)
        self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim))
        self.assert_not_retired(c)

    def test_changed_qty_is_not_authorized_by_old_no_send(self):
        c,_=self.initial()
        claim=self.new_claim(c,change_qty=True)
        self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_not_retired(c)

    def test_armed_possible_transport_never_released_after_restart(self):
        c,_=self.initial();p,checks=self.arm();self.assertIsNotNone(p)
        claim=self.new_claim(c)
        self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_not_retired(c)
        self.assertEqual(1,c.count(c.g.dispatch_journal))
        self.assertEqual("RISK_REFRESH_OUTSTANDING_RESERVATION",self.refresh_risk(c))

    def test_acknowledged_buy_never_released(self):
        from test_us_session_runtime import ack
        c,_=self.initial();p,checks=self.arm();self.assertIsNotNone(p)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(p,fake,**checks))
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",ack(c.runtime,c.inputs["identity"],c.symbol,"a","a","92","BUY"))
        claim=self.new_claim(c)
        self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_not_retired(c)
        self.assertEqual(["a"],fake.requests);self.assertEqual(1,c.count(c.g.ack_bindings))

    def test_partial_actual_fill_never_releases_cash_or_slot(self):
        from test_us_session_runtime import ack,receipt
        c,_=self.initial();p,checks=self.arm();self.assertIsNotNone(p)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(p,fake,**checks))
        ident=c.inputs["identity"]
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",ack(c.runtime,ident,c.symbol,"a","a","92","BUY"))
        d=c.runtime.receipts.receive(identity=ident,symbol=c.symbol,attempt_id="a",
            observation=receipt(ident,"a","92","BUY",2,1,str(c.inputs["limit_price"])),authoritative_fill=True)
        self.assertEqual("APPLIED",c.runtime.receipts.drain(d))
        claim=self.new_claim(c)
        self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim))
        self.assert_not_retired(c)
        with c.engine.connect() as db:
            row=db.execute(sa.select(c.buy.reserved).where(c.buy.reserved.c.attempt_id=="a")).mappings().one()
            self.assertEqual(1,row["filled_qty"]);self.assertGreater(row["filled_cost_micros"],0)
        self.assertEqual(["a"],fake.requests)

    def test_expired_new_policy_cannot_retire(self):
        c,_=self.initial();claim=self.new_claim(c)
        c.now+=timedelta(seconds=16)
        self.assertEqual("US_POLICY_EVIDENCE_UNPROVEN",self.reserve(claim));self.assert_not_retired(c)

    def test_retirement_does_not_reset_unrelated_cash_slot_or_cap(self):
        from dataclasses import replace
        from trader.us.rotation import theme_cluster_for
        c,_=self.initial()
        sym=sorted(c.runtime._workset.entry_candidates-{c.symbol})[0]
        ident=replace(c.inputs["identity"],lifecycle_id="next-"+sym)
        with c.engine.begin() as db:
            db.execute(c.g.custody.insert().values(market="US",account=c.account,symbol=sym,snapshot_id="other-zero",
                holding=0,orderable=0,uncertain=False))
            db.execute(c.g.binding.insert().values(market="US",account=c.account,epoch=c.us.epoch,owner="US_STANDARD",
                lifecycle=ident.lifecycle_id,symbol=sym))
        item,q,_,_=build(c.us,38,symbol=sym)
        quote=c.native_quote(sym,q.last,bid=q.bid,ask=q.ask)
        self.assertEqual(("QUEUED",),c.runtime.offer_bars(((item.bar,item.window),)))
        other=c.runtime.claim_next(Lane.ENTRY,term=1).claim;self.assertEqual(sym,other.item.event.symbol)
        selected=c.snapshot.selection;row=next(r for r in selected.pool.rows if r.symbol==sym)
        candidate=c.policy["candidate"]|dict(symbol=sym,rank_final30=selected.final_symbols.index(sym)+1,
            atr_pct=row.value,atr_status=row.status)
        candidate["theme_cluster"]=theme_cluster_for(sym,candidate)
        policy=c.policy|dict(candidate=candidate)
        inputs=c.inputs|dict(identity=ident,attempt_id="other",client_order_key="other",quote=quote,
            limit_price=quote.ask,custody_snapshot_id="other-zero")
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",c.runtime.reserve_verified_entry(other,policy=policy,**inputs).status)
        self.assertEqual(2,c.count(c.buy.slot_claims))
        with c.engine.connect() as db:
            old=dict(db.execute(sa.select(c.buy.reserved).where(c.buy.reserved.c.attempt_id=="other")).mappings().one())
            budget=dict(db.execute(sa.select(c.buy.slot_budget)).mappings().one())
        claim=self.new_claim(c)
        self.assertEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_retired(c,"a")
        with c.engine.connect() as db:
            current=dict(db.execute(sa.select(c.buy.reserved).where(c.buy.reserved.c.attempt_id=="other")).mappings().one())
            slots=db.execute(sa.select(c.buy.slot_claims.c.attempt_id)).scalars().all()
            self.assertEqual(["other"],slots);self.assertEqual(old,current);self.assertFalse(current["terminal"])
            self.assertEqual(budget,dict(db.execute(sa.select(c.buy.slot_budget)).mappings().one()))
        # Original independent refresh correctly blocks any still-outstanding
        # reservation; retiring a did not magically renew account/slot budget.
        self.assertEqual("RISK_REFRESH_OUTSTANDING_RESERVATION",self.refresh_after_retirement(c))

    def test_policy_expiry_during_final_native_read_cannot_retire(self):
        from unittest.mock import patch
        c,_=self.initial();claim=self.new_claim(c)
        old=c.now-timedelta(seconds=14)
        c.policy=c.policy|dict(snapshot_at=old,projected_risk=c.policy["projected_risk"]|dict(snapshot_at=old.isoformat()))
        gate=c.runtime._prepared_buy_quote;original=gate.still_current
        def delay(*args,**kw):
            c.now+=timedelta(seconds=2) # fresh candidate quote, expired native risk policy
            return original(*args,**kw)
        with patch.object(gate,"still_current",side_effect=delay):
            self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim))
        self.assert_not_retired(c)

    def test_wrong_writer_or_foreign_identity_cannot_retire(self):
        from dataclasses import replace
        c,_=self.initial();claim=self.new_claim(c)
        ident=c.inputs["identity"];c.inputs["writer_term"]=2
        self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_not_retired(c)
        c.inputs["writer_term"]=1;c.inputs["identity"]=replace(ident,account_id="foreign")
        self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_not_retired(c)

    def test_corrupt_original_link_or_noncontiguous_attempt_cannot_retire(self):
        c,_=self.initial();claim=self.new_claim(c);o=c.runtime._buy.outcomes
        with c.engine.begin() as db:
            original=db.execute(sa.select(o.c.native_us_buy_digest).where(o.c.attempt_id=="a")).scalar_one()
            db.execute(o.update().where(o.c.attempt_id=="a").values(native_us_buy_digest="f"*64))
        self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_not_retired(c)
        with c.engine.begin() as db:db.execute(o.update().where(o.c.attempt_id=="a").values(native_us_buy_digest=original))
        # Exact prior semantic attempt has distinct no-send record conflict;
        # an external ACK is independently covered by actual ACK test.
        with c.engine.begin() as db:
            db.execute(c.g.attempts.update().where(c.g.attempts.c.attempt_id=="a").values(attempt_no=2))
        self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_not_retired(c)

    def test_corrupt_no_send_audit_fences_semantic_retry(self):
        c,_=self.initial();claim=self.new_claim(c)
        self.assertEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim))
        self.assertEqual("RISK_REFRESHED_NO_ORDER_AUTHORITY",self.refresh_after_retirement(c))
        with c.engine.begin() as db:db.execute(c.g.local_no_send.update().values(us_buy_no_send_digest="f"*64))
        self.assertNotEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        self.assertEqual(1,c.count(c.buy.reserved));self.assertEqual(0,c.count(c.buy.slot_claims))

    def test_same_still_valid_risk_digest_must_not_retry_without_full_refresh(self):
        c,_=self.initial();old_policy=c.policy
        claim=self.new_claim(c)
        # Existing verified policy can remain valid across adjacent minutes;
        # its original snapshot/exposure digest must not quietly reset slots.
        c.policy=old_policy|dict(max_snapshot_age=timedelta(seconds=120))
        self.assertEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim))
        self.assert_retired(c,"a")
        self.assertEqual("US_PREPARED_BUY_RISK_REFRESH_REQUIRED",self.reserve(claim))
        self.assertEqual(1,c.count(c.buy.reserved));self.assertEqual(0,c.count(c.buy.slot_claims))
        # New full risk proof must observe after the local retirement.
        self.assertEqual("RISK_REFRESHED_NO_ORDER_AUTHORITY",self.refresh_after_retirement(c))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        p,checks=self.arm_new(c);self.assertIsNotNone(p)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(p,fake,**checks));self.assertEqual(["b"],fake.requests)

    def orphan_ack(self,c,client="a"):
        with c.engine.begin() as db:
            db.execute(c.g.ack_bindings.insert().values(attempt_id="orphan-"+client,market="US",account=c.account,
                symbol=c.symbol,side="BUY",trade_date=c.us.trading_date,exchange="NASD",broker_order_no="orphan-"+client,
                client_key=client,proof_digest="fixture-unlinked-local-evidence"))

    def orphan_dispatch(self,c):
        with c.engine.begin() as db:
            db.execute(c.g.dispatch_journal.insert().values(attempt_id="orphan",action_key=c.inputs["identity"].action_key,
                token_digest="f"*64,writer_term=1,snapshot_id="snap",status="POSSIBLE_SEND"))

    def test_orphan_same_client_ack_cannot_retire(self):
        c,_=self.initial();claim=self.new_claim(c);self.orphan_ack(c)
        self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_not_retired(c)

    def test_orphan_semantic_dispatch_cannot_retire(self):
        c,_=self.initial();claim=self.new_claim(c);self.orphan_dispatch(c)
        self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_not_retired(c)

    def test_orphan_physical_receipt_cannot_retire(self):
        c,_=self.initial();claim=self.new_claim(c)
        with c.engine.begin() as db:db.execute(c.g.receipts.insert().values(digest="f"*64,
            market="US",account=c.account,symbol=c.symbol,attempt_id="orphan",state="APPLIED",
            body={"observation":{"client_order_key":"a"}}))
        self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_not_retired(c)

    def test_orphan_same_scope_cancel_cannot_retire(self):
        c,_=self.initial();claim=self.new_claim(c)
        with c.engine.begin() as db:db.execute(c.g.cancel_proofs.insert().values(attempt_id="orphan",market="US",
            account=c.account,trade_date=c.us.trading_date,exchange="NASD",cancel_order_no="orphan",
            proof_digest="fixture-unlinked-local-evidence",filled=0,cancelled=2))
        self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_not_retired(c)

    def historical_same_symbol(self,c,*,mismatch_action=False,mismatch_client=False,mismatch_ack=False,mismatch_receipt=False,kind="receipt",side="BUY",numeric_alias=False):
        from dataclasses import asdict,replace
        from test_us_session_runtime import receipt
        ident=replace(c.inputs["identity"],lifecycle_id="historical-other-cycle",action="ENTRY" if side=="BUY" else "SELL:HARD_STOP")
        client="historical-foreign-client";aid="historical-attempt"
        with c.engine.begin() as db:
            acquired=c.g.claims.acquire(ident,attempt_id=aid,requested_qty=1,client_order_key=client,_conn=db)
            self.assertTrue(acquired.acquired)
            c.g.claims.record_observation(ident,attempt_id=aid,
                state="CANCELLED_ZERO_FILL" if kind=="cancel" else "FILLED",
                cumulative_filled_qty=0 if kind=="cancel" else 1,authoritative=True,_conn=db)
            common=dict(attempt_id=aid,market="US",account=c.account,symbol=c.symbol,
                action_key="f"*64 if mismatch_action else ident.action_key,
                client_key="incorrect-other-key" if mismatch_client else client,writer_term=1,terminal=True)
            if side=="BUY":
                db.execute(c.buy.reserved.insert().values(**common,epoch=c.us.epoch,qty=1,
                    price_micros=100_000_000,fee_micros=0,reserved_micros=100_000_000,currency="USD",
                    filled_qty=0 if kind=="cancel" else 1,filled_cost_micros=0 if kind=="cancel" else 100_000_000))
            else:
                db.execute(c.g.reservations.insert().values(**common,requested=1,filled=0 if kind=="cancel" else 1))
            db.execute(c.g.dispatch_journal.insert().values(attempt_id=aid,action_key=ident.action_key,
                token_digest="e"*64,writer_term=1,snapshot_id="historical",status="FAKE_ACK_OBSERVED"))
            db.execute(c.g.ack_bindings.insert().values(attempt_id=aid,market="US",account=c.account,symbol=c.symbol,
                side=side,trade_date=c.us.trading_date,exchange="NASD",broker_order_no="92" if numeric_alias else "historical-92",
                client_key="wrong-foreign-ack-key" if mismatch_ack else client,proof_digest="fixture-linked-historical"))
            if kind=="receipt":
                i=asdict(ident);i["trade_date"]=ident.trade_date.isoformat()
                native=receipt(ident,"wrong-receipt-key" if mismatch_receipt else client,"00092" if numeric_alias else "historical-92",side,1,1,"100")
                o=asdict(native);o["broker_trade_date"]=native.broker_trade_date.isoformat();o["execution_price"]=str(native.execution_price)
                db.execute(c.g.receipts.insert().values(digest="a"*64,market="US",account=c.account,symbol=c.symbol,
                    attempt_id=aid,body=dict(identity=i,symbol=c.symbol,attempt_id=aid,observation=o),state="APPLIED"))
            elif kind=="cancel":
                db.execute(c.g.cancel_proofs.insert().values(attempt_id=aid,market="US",account=c.account,
                    trade_date=c.us.trading_date,exchange="NASD",cancel_order_no="historical-cancel",
                    proof_digest="fixture-linked-historical",filled=0,cancelled=1))

    def test_mismatched_action_historical_ack_cannot_retire(self):
        c,_=self.initial();claim=self.new_claim(c)
        self.historical_same_symbol(c,mismatch_action=True,kind="ack")
        self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_not_retired(c)

    def test_mismatched_action_historical_applied_receipt_cannot_retire(self):
        c,_=self.initial();claim=self.new_claim(c)
        self.historical_same_symbol(c,mismatch_action=True,kind="receipt")
        self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_not_retired(c)

    def test_mismatched_client_historical_cancel_cannot_retire(self):
        c,_=self.initial();claim=self.new_claim(c)
        self.historical_same_symbol(c,mismatch_client=True,kind="cancel")
        self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_not_retired(c)

    def test_mismatched_ack_client_on_associated_attempt_cannot_retire(self):
        c,_=self.initial();claim=self.new_claim(c)
        self.historical_same_symbol(c,mismatch_ack=True,kind="ack")
        self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_not_retired(c)

    def test_mismatched_receipt_client_on_associated_attempt_cannot_retire(self):
        c,_=self.initial();claim=self.new_claim(c)
        self.historical_same_symbol(c,mismatch_receipt=True,kind="receipt")
        self.assertNotEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_not_retired(c)

    def test_correct_numeric_original_ack_alias_not_false_block(self):
        c,_=self.initial();claim=self.new_claim(c)
        self.historical_same_symbol(c,numeric_alias=True,kind="receipt")
        self.assertEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_retired(c,"a")

    def test_correct_unrelated_sell_receipt_not_false_block(self):
        c,_=self.initial();claim=self.new_claim(c)
        self.historical_same_symbol(c,side="SELL",kind="receipt")
        self.assertEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_retired(c,"a")

    def test_correct_unrelated_same_symbol_ack_receipt_does_not_block_retire(self):
        c,_=self.initial();claim=self.new_claim(c)
        self.historical_same_symbol(c,kind="receipt")
        self.assertEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_retired(c,"a")
        with c.engine.connect() as db:
            self.assertEqual("APPLIED",db.execute(sa.select(c.g.receipts.c.state).where(c.g.receipts.c.attempt_id=="historical-attempt")).scalar_one())
            self.assertEqual("FILLED",db.execute(sa.select(c.g.attempts.c.attempt_state).where(c.g.attempts.c.attempt_id=="historical-attempt")).scalar_one())

    def test_correct_unrelated_same_symbol_cancel_does_not_block_retire(self):
        c,_=self.initial();claim=self.new_claim(c)
        self.historical_same_symbol(c,kind="cancel")
        self.assertEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim));self.assert_retired(c,"a")
        self.assertEqual(1,c.count(c.g.cancel_proofs))

    def test_value_error_after_abandon_rolls_back_entire_transaction(self):
        from unittest.mock import patch
        c,_=self.initial();claim=self.new_claim(c)
        original=c.g.claims.abandon_created_before_submit
        def fail(*a,**kw):
            original(*a,**kw);raise ValueError("fixture failure after exact abandon")
        with patch.object(c.g.claims,"abandon_created_before_submit",side_effect=fail):
            with self.assertRaisesRegex(ValueError,"fixture failure"):self.reserve(claim)
        self.assert_not_retired(c)
        with c.engine.connect() as db:
            self.assertEqual("CREATED",db.execute(sa.select(c.g.attempts.c.attempt_state)).scalar_one())
            self.assertEqual("a",db.execute(sa.select(c.g.actions.c.active_attempt_id)).scalar_one())

    def test_two_exact_post_retirement_risk_rollovers_are_allowed(self):
        c,_=self.initial();claim=self.new_claim(c)
        self.assertEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim))
        self.assertEqual("RISK_REFRESHED_NO_ORDER_AUTHORITY",self.refresh_after_retirement(c))
        self.assertEqual("RISK_REFRESHED_NO_ORDER_AUTHORITY",self.refresh_after_retirement(c))
        self.assertEqual(2,c.count(c.buy.risk_refreshes))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        p,checks=self.arm_new(c);self.assertIsNotNone(p)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(p,fake,**checks));self.assertEqual(["b"],fake.requests)

    def test_missing_or_corrupt_risk_transition_chain_cannot_retry(self):
        c,_=self.initial();claim=self.new_claim(c)
        self.assertEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim))
        self.assertEqual("RISK_REFRESHED_NO_ORDER_AUTHORITY",self.refresh_after_retirement(c))
        self.assertEqual("RISK_REFRESHED_NO_ORDER_AUTHORITY",self.refresh_after_retirement(c))
        j=c.buy.risk_refreshes
        with c.engine.begin() as db:
            row=db.execute(sa.select(j).order_by(j.c.previous_digest)).mappings().first()
            db.execute(j.update().where(j.c.previous_digest==row["previous_digest"]).values(transition_digest="f"*64))
        self.assertEqual("US_PREPARED_BUY_RISK_REFRESH_UNPROVEN",self.reserve(claim))
        self.assertEqual(1,c.count(c.buy.reserved));self.assertEqual(0,c.count(c.buy.slot_claims))

    def test_orphan_ack_after_retirement_cannot_rearm_old_or_new_client(self):
        c,_=self.initial();claim=self.new_claim(c)
        self.assertEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim))
        self.assertEqual("RISK_REFRESHED_NO_ORDER_AUTHORITY",self.refresh_after_retirement(c));self.orphan_ack(c,"b")
        self.assertNotEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        self.assertEqual(1,c.count(c.buy.reserved));self.assertEqual(0,c.count(c.buy.slot_claims))
        with c.engine.begin() as db:db.execute(c.g.ack_bindings.delete())
        self.orphan_ack(c,"a")
        self.assertNotEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        self.assertEqual(1,c.count(c.buy.reserved));self.assertEqual(0,c.count(c.buy.slot_claims))

    def test_actual_sql_audit_insert_failure_rolls_back(self):
        c,_=self.initial();claim=self.new_claim(c)
        with c.engine.begin() as db:
            if db.dialect.name=="postgresql":
                db.exec_driver_sql("ALTER TABLE cc_v4_iso_local_no_send ADD CONSTRAINT fixture_no_send_fail CHECK (reason <> 'US_PREPARED_BUY_NEVER_ARMED_SUPERSEDED')")
            else:
                db.exec_driver_sql("CREATE TRIGGER fixture_no_send_fail BEFORE INSERT ON cc_v4_iso_local_no_send BEGIN SELECT RAISE(ABORT, 'fixture_no_send_fail'); END")
        with self.assertRaises(sa.exc.IntegrityError):self.reserve(claim)
        self.assert_not_retired(c)
        with c.engine.connect() as db:
            self.assertEqual("CREATED",db.execute(sa.select(c.g.attempts.c.attempt_state)).scalar_one())
            self.assertEqual("a",db.execute(sa.select(c.g.actions.c.active_attempt_id)).scalar_one())

    def test_retirement_rolls_back_after_partial_local_state_write(self):
        from unittest.mock import patch
        c,_=self.initial();claim=self.new_claim(c)
        original=c.g.claims.abandon_created_before_submit
        def fail(*a,**kw):
            original(*a,**kw);raise RuntimeError("fixture restart during local commit")
        with patch.object(c.g.claims,"abandon_created_before_submit",side_effect=fail):
            with self.assertRaisesRegex(RuntimeError,"fixture restart"):self.reserve(claim)
        self.assert_not_retired(c);self.assertEqual(0,c.count(c.g.local_no_send))

    @unittest.skipUnless(__import__("os").getenv("CC_V4_ISOLATED_PG")=="1","exact concurrent PostgreSQL writers")
    def test_concurrent_fresh_retire_one_audit_and_no_duplicate(self):
        from concurrent.futures import ThreadPoolExecutor
        c,_=self.initial();claim=self.new_claim(c)
        with ThreadPoolExecutor(max_workers=2) as p:
            results=list(p.map(lambda _:self.reserve(claim),range(2)))
        self.assertCountEqual(["US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED","US_PREPARED_BUY_RISK_REFRESH_REQUIRED"],results)
        self.assert_retired(c,"a");self.assertEqual(1,c.count(c.g.local_no_send));self.assertEqual(0,c.count(c.g.dispatch_journal))

    @unittest.skipUnless(__import__("os").getenv("CC_V4_US_BUY_RETIRE_REPLAY")=="1","dedicated identical-input benchmark")
    def test_same_input_native_normal_and_recovery(self):
        import importlib.util,os,statistics
        from time import perf_counter_ns
        from unittest.mock import patch
        from trader.compact_core_v4.buy_decision_handoff import IsolatedBuyDecisionHandoff
        import test_us_prepared_lifecycle as lifecycle
        spec=importlib.util.spec_from_file_location("trader.compact_core_v4._baseline_buy_retire_handoff",
            os.environ["CC_V4_BASELINE_BUY_RETIRE_HANDOFF"])
        old=importlib.util.module_from_spec(spec);spec.loader.exec_module(old)
        prior=old.IsolatedBuyDecisionHandoff.reserve_then_complete
        current=IsolatedBuyDecisionHandoff.reserve_then_complete
        prior_policy=old.IsolatedBuyDecisionHandoff.reserve_us_verified_policy
        current_policy=IsolatedBuyDecisionHandoff.reserve_us_verified_policy
        def stats(xs):
            return tuple(round(x,3) for x in (statistics.mean(xs),statistics.median(xs),max(xs),max(xs)))
        for n in (5,10,15):
            normal=[[],[]];buys=[[],[]];queries=[[],[]];recovery=[[],[]];recovery_sql=[[],[]]
            for pair in range(5):
                values={}
                for variant in ((0,1) if pair%2==0 else (1,0)):
                    for mode in ("normal","recovery"):
                        c=lifecycle.PreparedLifecycle("test_full_lifecycle_5");c.setUp()
                        try:
                            c.prepare(n);self.c=c
                            statements=[]
                            def count(*a):statements.append(1)
                            sa.event.listen(c.engine,"before_cursor_execute",count)
                            try:
                                with patch.object(IsolatedBuyDecisionHandoff,"reserve_then_complete",prior if variant==0 else current), \
                                        patch.object(IsolatedBuyDecisionHandoff,"reserve_us_verified_policy",prior_policy if variant==0 else current_policy):
                                    start=perf_counter_ns();c.prove_current_protection()
                                    claim=self.claim(eight=mode=="normal");bs=perf_counter_ns()
                                    self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
                                    if mode=="normal":
                                        p,checks=self.arm();self.assertIsNotNone(p)
                                        fake=FakeTransport("lost_ack")
                                        self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(p,fake,**checks))
                                        self.assertEqual("PERMIT_INVALID_OR_SPENT",c.runtime.dispatch_buy_fake(p,fake,**checks))
                                        self.assertEqual(["a"],fake.requests)
                                        end=perf_counter_ns()
                                        normal[variant].append((end-start)/1e6);buys[variant].append((end-bs)/1e6)
                                        queries[variant].append(len(statements))
                                    else:
                                        claim=self.new_claim(c,eight=True)
                                        self.assertEqual("RISK_REFRESH_OUTSTANDING_RESERVATION",self.refresh_risk(c))
                                        if variant==0:
                                            self.assertEqual("SLOT_SNAPSHOT_REFRESH_REQUIRED",self.reserve(claim))
                                            self.assert_not_retired(c)
                                        else:
                                            self.assertEqual("US_PREPARED_BUY_RETIRED_RISK_REFRESH_REQUIRED",self.reserve(claim))
                                            self.assertEqual("RISK_REFRESHED_NO_ORDER_AUTHORITY",self.refresh_after_retirement(c))
                                            self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
                                            p,checks=self.arm_new(c);self.assertIsNotNone(p)
                                            fake=FakeTransport("lost_ack")
                                            self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(p,fake,**checks))
                                            self.assertEqual("PERMIT_INVALID_OR_SPENT",c.runtime.dispatch_buy_fake(p,fake,**checks))
                                            self.assertEqual(["b"],fake.requests)
                                            self.assert_retired(c,"a")
                                        end=perf_counter_ns();recovery[variant].append((end-start)/1e6)
                                        recovery_sql[variant].append(len(statements))
                            finally:sa.event.remove(c.engine,"before_cursor_execute",count)
                            with c.engine.connect() as db:
                                rows=db.execute(sa.select(c.buy.reserved).where(c.buy.reserved.c.terminal.is_(False))).mappings().all()
                                self.assertEqual(1,len(rows))
                                r=rows[0]
                                self.assertEqual(2,r["qty"]);self.assertEqual("USD",r["currency"])
                                self.assertEqual(r["qty"]*r["price_micros"]+r["fee_micros"],r["reserved_micros"])
                                self.assertEqual(1,c.count(c.buy.slot_claims))
                                if mode=="normal":values[variant]=(r["qty"],r["reserved_micros"],r["currency"],r["terminal"])
                                else:self.assertEqual("a" if variant==0 else "b",r["attempt_id"])
                        finally:c.tearDown()
                self.assertEqual(values[0],values[1])
            print(f"V4_US_BUY_RETIRE_NORMAL holdings={n} candidates=8 pairs=5 full_mean_p50_p95_max_ms={stats(normal[0])}->{stats(normal[1])} BUY_to_fake_ms={stats(buys[0])}->{stats(buys[1])} SQL={queries} same_economics=1 duplicate=0")
            print(f"V4_US_BUY_RETIRE_RECOVERY holdings={n} candidates=8 pairs=5 baseline_blocked_0_of_5_ms={stats(recovery[0])} candidate_success_5_of_5_ms={stats(recovery[1])} SQL={recovery_sql} prior_fake=0 current_fake=1 duplicate=0")
