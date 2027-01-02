"""Validation-only common continuation arithmetic, chain and original gap.

Pure prospective fixture data are synthetic and never native authorization.
Actual legacy KR baseline reuses original fake transport/settlement/cancel
research solely to prove missing selected candidate root and raw cancel source.
"""
from dataclasses import replace
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
import json
import unittest
import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from tp1_common_orderless_continuation import (
    StageTargetRoot,NativeCancelSourceFixture,StageAttemptTerminalAudit,StageActionAudit,ContinuationCustodyAudit,
    ContinuationAudit,audit_continuation,generic_cancel_row_is_source_proof,KR_ACTION,US_ACTION,FIRST_KIND,LATER_KIND,
    dump,digest,hash_text,MAX_LEGS)
from test_tp1_common_original_baseline import OriginalKRTP1CommonAudit
from trader.settlement.schema import applications


def h(s):return hash_text(s)
DAY=date(2026,9,29)
T0=datetime(2026,9,29,14,0,tzinfo=timezone.utc)


def root(market,*,target=3,holding=4):
    owner="PB1" if market=="KR" else "US_STANDARD";symbol="005930" if market=="KR" else "AAA"
    ident=SemanticActionIdentity("practice",h("synthetic-account-"+market),market,"epoch-test",owner,"cycle-test",
        KR_ACTION if market=="KR" else US_ACTION,DAY)
    event_id,event_dg=h("first-"+market),h("first-event-"+market);contract=h("candidate-"+market)
    body=dict(key=dict(market=market,account=ident.account_id,owner=owner,cycle=ident.lifecycle_id,stage="TP1"),
        symbol=symbol,contract_sha=contract,enrollment_digest=h("projection-"+market),fixture_only=True,
        decision_epoch=ident.trading_epoch_id,decision_date=DAY.isoformat(),event_id=event_id,event_digest=event_dg,
        observed_at=T0.isoformat(),holding=holding,orderable=holding,target_qty=target)
    return StageTargetRoot(ident,symbol,dump(body),digest(body),contract,h("legacy-"+market),FIRST_KIND[market],
        h("buy-enrollment-"+market),h("buy-receipt-"+market),target,holding,event_id,event_dg,T0)


def leg(r,ordinal,requested,filled,*,prev=None,broker=None,client_override=None,attempt_override=None):
    i=r.identity;ex="KRX" if i.market=="KR" else "NASD";key=client_override or "client-"+str(ordinal);aid=attempt_override or "attempt-"+str(ordinal)
    when=T0+timedelta(seconds=ordinal*10);submitted=when+timedelta(seconds=1);observed=when+timedelta(seconds=2)
    b=broker if broker is not None else (str(ordinal).zfill(10) if i.market=="KR" else str(ordinal))
    notional=Decimal(filled)*Decimal(25+ordinal)
    receipt=h("receipt-"+str(ordinal)) if filled else None;ack=h("ACK-"+str(ordinal))
    cancel=None
    if filled<requested:
        # Deliberately synthetic market-shaped raw; exact native source parser
        # must be an independent adapter, not this arithmetic fixture.
        pages=[dict(order=b,requested=requested,filled=filled,cancelled=requested-filled,open_qty=0,source="FIXTURE_ONLY")]
        raw=dump(pages)
        cancel=NativeCancelSourceFixture(i.market,i.account_id,r.symbol,i.trading_epoch_id,i.lifecycle_id,
            i.action_key,aid,key,DAY,ex,b,str(1000+ordinal).zfill(10) if i.market=="KR" else "cancel-"+str(ordinal),requested,filled,requested-filled,0,
            observed,"query-"+str(ordinal),1,raw,hash_text(raw),ack,receipt,notional,"terminal-"+str(ordinal),ordinal*3)
    state="FILLED" if filled==requested else "CANCELLED_PARTIAL_FILL" if filled else "CANCELLED_ZERO_FILL"
    return StageAttemptTerminalAudit(ordinal,aid,key,i.action_key,r.target_digest,prev,DAY,ex,b,requested,filled,notional,state,
        h("stage-proof-"+str(ordinal)),r.proof_kind if ordinal==1 else LATER_KIND[i.market],
        h("event-"+str(ordinal)),h("event-digest-"+str(ordinal)),when,submitted,ack,h("journal-"+str(ordinal)),
        receipt,h("economic-proof-"+str(ordinal)),cancel.sha256 if cancel is not None else h("full-native-"+str(ordinal)),
        observed,"terminal-"+str(ordinal),ordinal*3,cancel)


def action(r,legs):
    total=sum(x.filled_qty for x in legs);remaining=r.target_qty-total
    state="SATISFIED" if remaining==0 else "PARTIALLY_SATISFIED" if total else "RETRYABLE"
    return StageActionAudit(r.identity.action_key,r.target_qty,total,remaining,total-legs[-1].filled_qty,None,state,legs[-1].trade_date)


def custody(r,legs,**changes):
    i=r.identity;n=r.initial_holding-sum(x.filled_qty for x in legs);last=legs[-1]
    x=ContinuationCustodyAudit(i.market,i.account_id,i.trading_epoch_id,i.lifecycle_id,r.symbol,
        "post-terminal-"+str(last.ordinal),last.terminal_custody_revision+1,n,n,
        last.terminal_observed_at+timedelta(seconds=1),last.terminal_observed_at+timedelta(seconds=2),
        timedelta(seconds=30),False,False,True,0,h("fresh-custody"))
    return replace(x,**changes)


def callbacks(r,legs,a,c):
    # These are synthetic exact comparisons, never actual source validation.
    return dict(verify_root=lambda proposed:proposed==r,
                verify_attempt=lambda rr,ll:rr==r and ll in legs,
                verify_current=lambda rr,ll,aa,cc:(rr,ll,aa,cc)==(r,legs,a,c))


def invoke(r,legs,a=None,c=None,**kw):
    a=a or action(r,legs);c=c or custody(r,legs)
    return audit_continuation(root=r,legs=legs,action=a,custody=c,**(callbacks(r,legs,a,c)|kw))


class PureContinuationContractTests(unittest.TestCase):
    def diagnostic(self,result,status,filled=None,remaining=None,q=0):
        self.assertEqual(status,result.status)
        self.assertEqual((filled,remaining,q),(result.confirmed_stage_fill,result.remaining_target,result.diagnostic_qty))
        self.assertFalse(result.order_authorized);self.assertFalse(result.stage_completed)

    def test_partial_and_zero_cancel_both_markets(self):
        for m in ("KR","US"):
            r=root(m);a=leg(r,1,3,1)
            x=invoke(r,(a,));self.diagnostic(x,"REMAINDER_AUDIT_ONLY",1,2,2)
            self.assertEqual(Decimal(26),x.cumulative_notional)
            z=leg(r,1,3,0)
            self.diagnostic(invoke(r,(z,)),"REMAINDER_AUDIT_ONLY",0,3,3)
            row=dict(attempt_id=a.attempt_id,market=m,account=r.identity.account_id,trade_date=DAY,exchange=a.exchange,
                cancel_order_no=a.cancel.cancel_order_no,proof_digest=a.cancel.sha256,filled=1,cancelled=2)
            self.assertTrue(generic_cancel_row_is_source_proof(row=row,source=a.cancel))
            self.assertFalse(generic_cancel_row_is_source_proof(row=row))
            self.assertFalse(generic_cancel_row_is_source_proof(row=row|{"proof_digest":"opaque"},source=a.cancel))

    def test_contiguous_multiple_attempts_and_no_virtual_stage_completion(self):
        for m in ("KR","US"):
            r=root(m);a=leg(r,1,3,1);b=leg(r,2,2,1,prev=a.terminal_chain_digest(r));c=leg(r,3,1,1,prev=b.terminal_chain_digest(r))
            x=invoke(r,(a,b));self.diagnostic(x,"REMAINDER_AUDIT_ONLY",2,1,1);self.assertEqual(Decimal(53),x.cumulative_notional)
            x=invoke(r,(a,b,c));self.diagnostic(x,"TARGET_ECONOMICS_REACHED_AUDIT_ONLY",3,0,0);self.assertEqual(Decimal(81),x.cumulative_notional)
            self.assertEqual(c.terminal_chain_digest(r),x.terminal_chain_digest)
            # Later legs may be fully filled smaller amounts only when they
            # were already exact terminal requests <= remaining target.
            r2=root(m,target=4,holding=5);a2=leg(r2,1,4,1);b2=leg(r2,2,1,1,prev=a2.terminal_chain_digest(r2))
            self.diagnostic(invoke(r2,(a2,b2)),"REMAINDER_AUDIT_ONLY",2,2,2)

    def test_known_current_custody_cap_and_no_fake_fill(self):
        r=root("US");a=leg(r,1,3,1);legs=(a,)
        c=custody(r,legs,orderable=1,unreflected_local_reserved=1)
        self.diagnostic(invoke(r,legs,c=c),"REMAINDER_AUDIT_ONLY",1,2,0)
        c=replace(c,unreflected_local_reserved=0)
        self.diagnostic(invoke(r,legs,c=c),"REMAINDER_AUDIT_ONLY",1,2,1)
        self.diagnostic(invoke(r,legs,c=custody(r,legs,holding=0,orderable=0)),"CUSTODY_ZERO_NOT_SYNTHETIC_TP_FILL",1,2)
        self.diagnostic(invoke(r,legs,c=custody(r,legs,holding=2,orderable=2)),"OTHER_ECONOMIC_CHANGE_UNPROVEN",1,2)
        bad_cases=(dict(reflection_proven=False),dict(uncertain=True),dict(unresolved=True),
                   dict(snapshot_id=a.terminal_custody_snapshot_id),dict(revision=a.terminal_custody_revision),
                   dict(observed_at=a.terminal_observed_at),dict(now=a.terminal_observed_at+timedelta(seconds=35)),
                   dict(source_digest="not-sha"),dict(max_age=timedelta(seconds=31)))
        for bad in bad_cases:
            self.diagnostic(invoke(r,legs,c=custody(r,legs,**bad)),"CURRENT_CUSTODY_OR_DEBT_UNPROVEN",1,2)
        self.diagnostic(invoke(r,legs,c=custody(r,legs,epoch="different")),"CURRENT_CUSTODY_UNPROVEN",1,2)

    def test_no_current_or_root_authorization_from_caller(self):
        r=root("KR");a=leg(r,1,3,1);legs=(a,)
        self.diagnostic(invoke(r,legs,verify_root=lambda _:False),"FROZEN_CANDIDATE_ROOT_UNPROVEN")
        self.diagnostic(invoke(r,legs,verify_attempt=lambda *_:False),"TERMINAL_ATTEMPT_CHAIN_UNPROVEN")
        self.diagnostic(invoke(r,legs,verify_current=lambda *_:False),"CURRENT_CUSTODY_OR_DEBT_UNPROVEN",1,2)
        self.diagnostic(invoke(r,legs,a=replace(action(r,legs),active_attempt_id=a.attempt_id,action_state="UNCERTAIN")),"WAIT_ORIGINAL_TERMINAL")
        for wrong in (replace(r,proof_kind="legacy-generic"),replace(r,target_digest=h("wrong")),
                      replace(r,identity=replace(r.identity,action="SELL:TP1"))):
            self.diagnostic(invoke(wrong,legs),"FROZEN_CANDIDATE_ROOT_UNPROVEN")

    def test_per_leg_and_cumulative_corruption_denied(self):
        r=root("US");a=leg(r,1,3,1);b=leg(r,2,2,1,prev=a.terminal_chain_digest(r))
        variants=[replace(a,receipt_digest=None),replace(a,cancel=None),replace(a,terminal_native_witness_digest=h("wrong")),
            replace(a,cumulative_notional=Decimal(0)),replace(a,target_digest=h("wrong")),
            replace(a,proof_kind=LATER_KIND["US"]),replace(a,ordinal=2),replace(a,state="ACKED"),
            replace(a,requested_qty=2),replace(a,previous_terminal_chain_digest=h("unexpected")),
            replace(a,cancel=replace(a.cancel,raw_pages_digest=h("wrong"))),
            replace(a,cancel=replace(a.cancel,raw_pages_json="x"*262145)),
            replace(a,cancel=replace(a.cancel,cancel_order_no=a.broker_order_no))]
        for x in variants:self.diagnostic(invoke(r,(x,)),"TERMINAL_ATTEMPT_CHAIN_UNPROVEN")
        # Coherent rehash of raw pages still denied by independent callback.
        raw=dump([dict(order="other",fixture=True)])
        cx=replace(a.cancel,raw_pages_json=raw,raw_pages_digest=hash_text(raw))
        xx=replace(a,cancel=cx,terminal_native_witness_digest=cx.sha256)
        self.assertTrue(xx.valid(r))
        self.diagnostic(invoke(r,(xx,),verify_attempt=lambda rr,ll:ll==a),"TERMINAL_ATTEMPT_CHAIN_UNPROVEN")
        self.assertTrue(leg(r,2,2,1,prev=a.terminal_chain_digest(r),client_override=a.client_key).valid(r))
        self.assertTrue(leg(r,2,2,1,prev=a.terminal_chain_digest(r),attempt_override=a.attempt_id).valid(r))
        for x in (replace(b,ordinal=3),replace(b,previous_terminal_chain_digest=h("wrong")),
                  leg(r,2,2,1,prev=a.terminal_chain_digest(r),client_override=a.client_key),
                  leg(r,2,2,1,prev=a.terminal_chain_digest(r),attempt_override=a.attempt_id),
                  replace(b,event_observed_at=a.terminal_observed_at),
                  leg(r,2,2,1,prev=a.terminal_chain_digest(r),broker="0001"),
                  leg(r,2,3,1,prev=a.terminal_chain_digest(r))):
            self.diagnostic(invoke(r,(a,x)),"TERMINAL_ATTEMPT_CHAIN_UNPROVEN")
        # Rehash structurally valid cancellation/source duplicates; common
        # chain itself must deny even with synthetic matching callbacks.
        dup_cancel=replace(b.cancel,cancel_order_no=a.cancel.cancel_order_no)
        dup=replace(b,cancel=dup_cancel,terminal_native_witness_digest=dup_cancel.sha256)
        self.assertTrue(dup.valid(r));self.diagnostic(invoke(r,(a,dup)),"TERMINAL_ATTEMPT_CHAIN_UNPROVEN")
        cross=leg(r,2,2,1,prev=a.terminal_chain_digest(r),broker=a.cancel.cancel_order_no)
        self.assertTrue(cross.valid(r));self.diagnostic(invoke(r,(a,cross)),"TERMINAL_ATTEMPT_CHAIN_UNPROVEN")
        old_rev=replace(b.cancel,custody_revision=a.terminal_custody_revision)
        stale=replace(b,cancel=old_rev,terminal_native_witness_digest=old_rev.sha256,terminal_custody_revision=a.terminal_custody_revision)
        self.assertTrue(stale.valid(r));self.diagnostic(invoke(r,(a,stale)),"TERMINAL_ATTEMPT_CHAIN_UNPROVEN")
        for duplicate_event in (replace(b,event_id=a.event_id),replace(b,event_digest=a.event_digest)):
            self.assertTrue(duplicate_event.valid(r));self.diagnostic(invoke(r,(a,duplicate_event)),"TERMINAL_ATTEMPT_CHAIN_UNPROVEN")
        # Numeric cancel alias conflict is independent of original broker ID.
        first_cancel=replace(a.cancel,cancel_order_no="100")
        ca=replace(a,cancel=first_cancel,terminal_native_witness_digest=first_cancel.sha256)
        cb=leg(r,2,2,1,prev=ca.terminal_chain_digest(r));second_cancel=replace(cb.cancel,cancel_order_no="000100")
        cb=replace(cb,cancel=second_cancel,terminal_native_witness_digest=second_cancel.sha256)
        self.assertTrue(ca.valid(r) and cb.valid(r));self.diagnostic(invoke(r,(ca,cb)),"TERMINAL_ATTEMPT_CHAIN_UNPROVEN")
        # Canonical KR cancel identity likewise cannot repeat.
        kr=root("KR");ka=leg(kr,1,3,1);kb=leg(kr,2,2,1,prev=ka.terminal_chain_digest(kr))
        kc=replace(kb.cancel,cancel_order_no=ka.cancel.cancel_order_no);kb=replace(kb,cancel=kc,terminal_native_witness_digest=kc.sha256)
        self.assertTrue(kb.valid(kr));self.diagnostic(invoke(kr,(ka,kb)),"TERMINAL_ATTEMPT_CHAIN_UNPROVEN")
        legs=(a,b)
        for x in (replace(action(r,legs),target_qty=4),replace(action(r,legs),filled_qty_before_attempt=0),
                  replace(action(r,legs),cumulative_filled_qty=1),replace(action(r,legs),remaining_target_qty=0)):
            self.diagnostic(invoke(r,legs,a=x),"STAGE_CUMULATIVE_OR_ACTION_UNPROVEN")
        too_many=(a,)*(MAX_LEGS+1)
        self.diagnostic(invoke(r,too_many,a=action(r,legs),c=custody(r,legs)),"TERMINAL_ATTEMPT_CHAIN_UNPROVEN")
        print("TP1_ORDERLESS_CHAIN_SYNTHETIC_CONTROLS",json.dumps(dict(markets=["KR","US"],candidate_orders=0,
            native_auth=False,coherent_source_rehash_denied_by_independent_fixture_callback=True,
            stage_completion_authorized=False,arithmetic_and_chain_negative_controls=True),sort_keys=True))


class LegacyNativeCancelBoundary(OriginalKRTP1CommonAudit):
    def test_native_tp_partial_then_exact_cancel_preserves_target_but_no_standard_retry(self):
        # Exact previously verified original native fake legacy TP1 path;
        # no new candidate proof, no new experimental order or retry.
        super().test_native_tp_partial_then_exact_cancel_preserves_target_but_no_standard_retry()
        with self.engine.connect() as c:
            a=dict(c.execute(sa.select(self.g.actions)).mappings().one())
            r=dict(c.execute(sa.select(self.g.reservations)).mappings().one())
            cancel=dict(c.execute(sa.select(self.g.cancel_proofs)).mappings().one())
            app=dict(c.execute(sa.select(applications)).mappings().one())
            self.assertEqual((2,1,1),(a["target_qty"],a["cumulative_filled_qty"],a["remaining_target_qty"]))
            self.assertEqual((2,1,True),(r["requested"],r["filled"],r["terminal"]))
            self.assertEqual((1,Decimal(108)),(app["applied_qty"],app["applied_notional"]))
            self.assertEqual("synthetic-terminal-cancel",cancel["proof_digest"])
            self.assertNotIn("raw_pages_json",cancel);self.assertNotIn("observed_at",cancel)
            self.assertFalse(generic_cancel_row_is_source_proof(row=cancel))
            self.assertFalse(sa.inspect(self.engine).has_table("cc_v4_fixture_tp1_target"))
            # Original legacy stage claim/cancel proof cannot become typed
            # candidate root and may not authorize a common retry.
            denied=audit_continuation(root=None,legs=(),action=None,custody=None,
                verify_root=lambda _:False,verify_attempt=lambda *_:False,verify_current=lambda *_:False)
            self.assertEqual("FROZEN_CANDIDATE_ROOT_UNPROVEN",denied.status)
            self.assertFalse(denied.order_authorized);self.assertFalse(denied.stage_completed)
        self.assertEqual(1,self.count(self.g.attempts));self.assertEqual(1,self.count(self.g.dispatch_journal))
        print("TP1_ORDERLESS_NATIVE_BASELINE_DENIED",json.dumps(dict(actual_legacy_target=2,actual_settled_fill=1,
            actual_generic_cancel_row=True,raw_cancel_pages_retained=False,cancel_observed_clock_retained=False,
            original_fake_sell_posts=1,experimental_sell_posts=0,typed_root=False,retry_authorized=False),sort_keys=True))
