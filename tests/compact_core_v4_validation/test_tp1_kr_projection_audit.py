"""Validation-only original vs projected KR typed BUY reader.

Actual original native-shaped BUY lifecycle, one typed nonpolicy enrollment.
Repetition counts 1/5/10/15 are read invocations, NOT independent holdings.
All mutations occur in isolated savepoints and roll back; no real KIS/SELL.
"""
from collections import defaultdict
from decimal import Decimal
from hashlib import sha256
from time import perf_counter_ns
from unittest.mock import patch
import json
import unittest
import sqlalchemy as sa
from tp1_common_typed_contract_bridge import SelectedTypedFixtureEnrollmentProbe,read_typed_enrollment
from test_tp1_typed_common_read_profile import KRCommonTypedReadProfile,profile_builder,profile_verify_history,profile_verify_current,stats
import test_tp1_native_buy_enrollment_fixture as fixtures
from trader.settlement.schema import applications,evidence


class KRProjectionAudit(KRCommonTypedReadProfile):
    # Override inherited one test, not add an extra inherited fixture case.
    def test_original_native_kr_terminal_common_read_profile(self):
        def factory(runtime,*,ident,symbol,claim,style):
            return SelectedTypedFixtureEnrollmentProbe(runtime,ident=ident,symbol=symbol,claim=claim,style=style,
                build_adapter=profile_builder,verify_current_adapter=profile_verify_current)
        with patch.object(fixtures,"FixtureEnrollmentProbe",side_effect=factory):
            fixtures.KRAtomicEnrollment.test_kr_actual_new_buy_atomic_enrollment_rollback_replay(self)

    def confirm_terminal(self,probe,rt,receipt,expected_dg,notional):
        fixtures.AtomicFixtureChecks.confirm_terminal(self,probe,rt,receipt,expected_dg,notional)
        before=self.original_snapshot(rt);sidecar_before=[dict(x) for x in self._all(probe.table)]
        g=rt._gateway;cash=rt._cash_gate
        key=dict(market="KR",account=probe.ident.account_id,symbol=probe.symbol)
        writer_key={k:v for k,v in key.items() if k!="symbol"}
        def locks(c):
            w=g._locked(c,g.writer,writer_key,"term");h=g._locked(c,g.custody,key,"holding")
            self.assertEqual((1,2,False),(w["term"],h["holding"],h["uncertain"]))
        def read(c,projected,*,receipt_id=receipt,verifier=profile_verify_history):
            return read_typed_enrollment(c,runtime=rt,enrollment_table=probe.table,identity=probe.ident,
                symbol=probe.symbol,receipt_digest=receipt_id,verify_historical_adapter=verifier,_projected_kr=projected)
        def equal(c,expected,**kw):
            a,b=read(c,False,**kw),read(c,True,**kw)
            self.assertEqual(a,b)
            self.assertEqual(expected,a.status);self.assertFalse(a.order_authorized)
            return a
        good="TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY";bad="TYPED_ENROLLMENT_OR_ORIGINAL_BUY_UNPROVEN"
        with self.engine.begin() as c:
            locks(c);expected=equal(c,good)
            self.assertEqual((2,Decimal(49),probe.contract_sha,expected_dg),
                (expected.verified_applied_qty,expected.verified_applied_notional,expected.candidate_sha,expected.enrollment_digest))
            equal(c,"TYPED_BUY_COMMITMENT_AUDIT_ONLY",receipt_id=None)
            equal(c,bad,receipt_id="f"*64)
            equal(c,bad,verifier=lambda b,**kw:False)
            attempt=expected.context.attempt_id
            def where(t,key,value):return t.c[key]==value
            def get(t,k,v):return dict(c.execute(sa.select(t).where(where(t,k,v))).mappings().one())
            en=get(probe.table,"attempt_id",attempt);out=get(rt._buy.outcomes,"attempt_id",attempt)
            event=out["identity"];app=c.execute(sa.select(applications).where(applications.c.client_order_key==expected.context.client_key)).mappings().one()
            econ=app["settlement_key"];evid=app["last_evidence_id"]
            def update(t,k,v,**changes):
                self.assertEqual(1,c.execute(t.update().where(where(t,k,v)).values(**changes)).rowcount)
            def delete(t,k,v):
                self.assertEqual(1,c.execute(t.delete().where(where(t,k,v))).rowcount)
            def insert_copy(t,k,v,**changes):
                original=get(t,k,v);c.execute(t.insert().values(**(original|changes)))
            cases=[
                ("missing_enrollment","TYPED_ENROLLMENT_ABSENT",lambda:delete(probe.table,"attempt_id",attempt)),
                ("missing_outcome",bad,lambda:delete(rt._buy.outcomes,"attempt_id",attempt)),
                ("missing_bar",bad,lambda:delete(rt._inbox.events,"identity",event)),
                ("missing_cash_reservation",bad,lambda:delete(cash.reserved,"attempt_id",attempt)),
                ("missing_attempt",bad,lambda:delete(g.attempts,"attempt_id",attempt)),
                ("missing_action",bad,lambda:(delete(g.attempts,"attempt_id",attempt),delete(g.actions,"action_key",probe.ident.action_key))),
                ("missing_ack",bad,lambda:delete(g.ack_bindings,"attempt_id",attempt)),
                ("missing_journal",bad,lambda:delete(g.dispatch_journal,"attempt_id",attempt)),
                ("missing_receipt",bad,lambda:delete(g.receipts,"digest",receipt)),
                ("missing_application",bad,lambda:delete(applications,"settlement_key",econ)),
                ("missing_evidence",bad,lambda:delete(evidence,"evidence_id",evid)),
                ("missing_refresh",bad,lambda:delete(cash.cash_refreshes,"attempt_id",attempt)),
                ("changed_enrollment_digest",bad,lambda:update(probe.table,"attempt_id",attempt,digest="f"*64)),
                ("changed_outcome_evidence",bad,lambda:update(rt._buy.outcomes,"attempt_id",attempt,native_evidence="f"*64)),
                ("changed_outcome_price",bad,lambda:update(rt._buy.outcomes,"attempt_id",attempt,price_micros=out["price_micros"]+1)),
                ("changed_outcome_fee",bad,lambda:update(rt._buy.outcomes,"attempt_id",attempt,fee_micros=out["fee_micros"]+1)),
                ("changed_outcome_currency",bad,lambda:update(rt._buy.outcomes,"attempt_id",attempt,currency="USD")),
                ("changed_bar_state",bad,lambda:update(rt._inbox.events,"identity",event,state="NO_ORDER")),
                ("changed_native_flag",bad,lambda:update(cash.reserved,"attempt_id",attempt,native_kr_order_required=False)),
                ("changed_native_mode",bad,lambda:update(cash.reserved,"attempt_id",attempt,native_economics_mode=None)),
                ("changed_reservation_price",bad,lambda:update(cash.reserved,"attempt_id",attempt,price_micros=out["price_micros"]+1)),
                ("changed_reservation_terminal",bad,lambda:update(cash.reserved,"attempt_id",attempt,terminal=False)),
                ("changed_action_owner",bad,lambda:update(g.actions,"action_key",probe.ident.action_key,strategy_owner="KR_INFINITE")),
                ("changed_attempt_order",bad,lambda:update(g.attempts,"attempt_id",attempt,attempt_no=2)),
                ("extra_attempt",bad,lambda:insert_copy(g.attempts,"attempt_id",attempt,attempt_id="proj-extra",attempt_no=2,client_order_key="proj-extra")),
                ("changed_attempt_authoritative",bad,lambda:update(g.attempts,"attempt_id",attempt,authoritative=False)),
                ("changed_ack_client",bad,lambda:update(g.ack_bindings,"attempt_id",attempt,client_key="proj-wrong")),
                ("changed_ack_native_digest",bad,lambda:update(g.ack_bindings,"attempt_id",attempt,native_receipt_digest="bad")),
                ("changed_journal_event",bad,lambda:update(g.dispatch_journal,"attempt_id",attempt,kr_native_intent=get(g.dispatch_journal,"attempt_id",attempt)["kr_native_intent"]|{"event_digest":"f"*64})),
                ("changed_journal_evidence",bad,lambda:update(g.dispatch_journal,"attempt_id",attempt,kr_native_intent=get(g.dispatch_journal,"attempt_id",attempt)["kr_native_intent"]|{"evidence":"f"*64})),
                ("changed_journal_portfolio",bad,lambda:update(g.dispatch_journal,"attempt_id",attempt,kr_native_intent=get(g.dispatch_journal,"attempt_id",attempt)["kr_native_intent"]|{"portfolio_epoch_id":"proj-wrong"})),
                ("changed_receipt_state",bad,lambda:update(g.receipts,"digest",receipt,state="CONFLICT")),
                ("extra_pending_receipt",bad,lambda:insert_copy(g.receipts,"digest",receipt,digest="c"*64,state="PENDING")),
                ("extra_cancel",bad,lambda:c.execute(g.cancel_proofs.insert().values(attempt_id=attempt,market="KR",
                    account=probe.ident.account_id,trade_date=probe.ident.trade_date,exchange="KRX",cancel_order_no="proj-cancel",
                    proof_digest="d"*64,filled=1,cancelled=1))),
                ("changed_application_notional",bad,lambda:update(applications,"settlement_key",econ,applied_notional=50)),
                ("changed_application_evidence_pointer",bad,lambda:update(applications,"settlement_key",econ,last_evidence_id="proj-wrong")),
                ("changed_evidence_digest",bad,lambda:update(evidence,"evidence_id",evid,evidence_digest="f"*64)),
                ("changed_evidence_qty",bad,lambda:update(evidence,"evidence_id",evid,confirmed_cumulative_qty=1)),
                ("changed_cash_refresh_prior",bad,lambda:update(cash.cash_refreshes,"attempt_id",attempt,previous_snapshot_id="proj-wrong")),
            ]
            results=[]
            for label,status,mutate in cases:
                with self.subTest(label=label):
                    nested=c.begin_nested()
                    try:
                        mutate();equal(c,status)
                        results.append(label)
                    finally:nested.rollback()
                    self.assertEqual(expected,equal(c,good))
            self.assertEqual(len(cases),len(results))
        raw={}
        for load in (1,5,10,15):
            samples={"OLD":[],"PROJECTED":[]}
            trace={"sample":None};starts={}
            def start(c,cursor,statement,parameters,context,executemany):
                starts[id(context)]=(perf_counter_ns()," ".join(statement.split()))
            def end(c,cursor,statement,parameters,context,executemany):
                began,sql=starts.pop(id(context));trace["sample"].append((sql,(perf_counter_ns()-began)/1e6,
                     cursor.rowcount if type(cursor.rowcount) is int and cursor.rowcount>=0 else None))
            def sample(label,measured):
                with self.engine.begin() as c:
                    locks(c);trace["sample"]=[]
                    sa.event.listen(self.engine,"before_cursor_execute",start);sa.event.listen(self.engine,"after_cursor_execute",end)
                    began=perf_counter_ns()
                    try:
                        for _ in range(load):self.assertEqual(expected,read(c,label=="PROJECTED"))
                    finally:
                        elapsed=(perf_counter_ns()-began)/1e6
                        sa.event.remove(self.engine,"after_cursor_execute",end);sa.event.remove(self.engine,"before_cursor_execute",start)
                    rows=trace["sample"];trace["sample"]=None
                    self.assertTrue(all(x[0].upper().startswith("SELECT") for x in rows))
                    self.assertEqual(load*(15 if label=="OLD" else 2),len(rows))
                    if measured:samples[label].append(dict(wall_ms=round(elapsed,4),dbapi_ms=round(sum(x[1] for x in rows),4),
                        sql=len(rows),rows=[x[2] for x in rows]))
            for i in range(4):sample("OLD" if i%2==0 else "PROJECTED",False)
            for i in range(12):
                for label in ("OLD","PROJECTED") if i%2==0 else ("PROJECTED","OLD"):sample(label,True)
            raw[load]=samples
            summary={k:dict(wall=stats([v["wall_ms"] for v in rr]),dbapi=stats([v["dbapi_ms"] for v in rr]),
                    sql=sorted(set(v["sql"] for v in rr))) for k,rr in samples.items()}
            print("COMMON_KR_PROJECTION_PROFILE",json.dumps(dict(invocations=load,holdings=1,paired=12,warmups=4,summary=summary,
                same_writer_scope=True,lock_and_commit_excluded=True,nonpolicy=True),sort_keys=True))
        self.assertEqual(before,self.original_snapshot(rt));self.assertEqual(sidecar_before,[dict(x) for x in self._all(probe.table)])
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(1,self.count(self.g.dispatch_journal))
        print("COMMON_KR_PROJECTION_PARITY",json.dumps(dict(corruptions=len(results),restored=len(results),labels=results,
            exact_output=True,original_state_unchanged=True,sell_posts=0,fixture_nonpolicy=True,
            snapshots_projected=2,actual_holding_count=1),sort_keys=True))
        print("COMMON_KR_PROJECTION_RAW",json.dumps(raw,sort_keys=True))
