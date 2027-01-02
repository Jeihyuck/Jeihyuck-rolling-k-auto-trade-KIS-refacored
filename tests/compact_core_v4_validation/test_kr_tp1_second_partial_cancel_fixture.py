"""Actual selected second partial1/cancel2 and orderless same-cycle remainder2."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch,Mock
from zoneinfo import ZoneInfo
import json
import sqlalchemy as sa
from test_kr_tp1_selected_retry_fixture import KRActualOrdinal2
from kr_tp1_selected_retry_fixture import SPEC
from kr_tp1_second_partial_cancel_fixture import KRSecondPartialCancelFixture,KRSecondPartialProof,MODE,SECOND_CHILD,SECOND_QUERY
from kr_tp1_selected_cancel_fixture import ATTEMPT,FillCapture,one
from tp1_common_orderless_continuation import dump,digest,hash_text,audit_continuation,audit_kr_native_second_cancelled_terminal_fixture
from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest
from trader.compact_core_v4.cancel_recovery import IsolatedCancelRecovery
from trader.compact_core_v4.kr_tp_stage_ledger import read_stage_ledger
from trader.compact_core_v4.settlement_inbox import _decode_sell_receipt
from trader.settlement.core import SettlementConflict,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence

class KRActualSecondPartialCancel(KRActualOrdinal2):
    retry_type=KRSecondPartialCancelFixture

    def exact_snapshot(self):
        m=self.retry
        with self.engine.connect() as c:
            return self.rows_snapshot(c)+tuple((tab.name,tuple(sorted((dict(x) for x in c.execute(sa.select(tab)).mappings()),key=repr)))
                for tab in (m.bindings,m.cancel_sidecar))

    def test_actual_second_partial_cancel_base0_rollback_base2_orderless_only(self):
        cap1,cancel1,claim,hp,snapshot,cutoff=self.fixture();m=self.retry;e=self.executor
        with m.installed():
            out=m.reserve(claim,hp,snapshot)
            self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",SPEC.attempt),(out.status,out.attempt_id))
            with self.engine.connect() as c:
                res=one(c,self.g.reservations,attempt_id=SPEC.attempt)
                p=one(c,self.rt._sell.outcomes,attempt_id=SPEC.attempt)["native_kr_proof"]
            self.assertEqual((MODE,3,5,2),(p["attempt_mode"],res["requested"],p["root_target_qty"],p["prior_fill"]))
            permit=m.preio.arm_selected(SPEC.attempt,snapshot);self.assertIsNotNone(permit)
            self.assertEqual("FAKE_ACK_OBSERVED",m.preio.dispatch_selected(permit,self.transport))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",m.preio.dispatch_selected(permit,self.transport))
            ack,full=self.second_sources(m,res["requested"],26)
            rows=full.rows[:-1]+(full.rows[-1]|{"tot_ccld_qty":"1","tot_ccld_amt":"26","rmn_qty":"2"},)
            book=replace(full,query_id="fixture-native-ordinal2-partial1-distinct",rows=rows,rows_sha256=raw_rows_digest(rows))
            m.acks[SPEC.stage]=ack;m.books[SPEC.stage]=book
            bound=dict(identity=e.identity,symbol=self.symbol,attempt_id=SPEC.attempt,client_key=SPEC.client)
            self.assertEqual("ACK_BOUND_NO_DISPATCH",m.receipts.bind_sell_ack(**bound,receipt=ack))
            self.retry_state(state="IN_FLIGHT",total=2,remaining=3,active=SPEC.attempt,attempt_state="ACKED",filled=0,authoritative=True)
            with self.assertRaises(SettlementConflict):m.receipts.receive_sell(**bound,broker_order_no=SPEC.odno,book=full)
            self.now+=timedelta(seconds=2)
            rr=m.receipts.receive_sell(**bound,broker_order_no=SPEC.odno,book=book)
            # Actual selected partial-mode base0 witness, not only former
            # full-mode regression. Persisted coherent zero placeholders
            # cannot satisfy the fresh native INSERT1+1 callback.
            before_partial=self.exact_snapshot()
            with self.engine.connect() as c:
                partial_row=one(c,self.g.receipts,digest=rr)
                _,_,partial_obs,_,_=_decode_sell_receipt(partial_row,rr)
            key=canonical_settlement_key(partial_obs);eid=_evidence_id(partial_obs)
            fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
                "client_order_key","broker_trade_date","exchange","side","currency")
            scope_fields={f:getattr(partial_obs,f) for f in fields}
            app_values=dict(**scope_fields,settlement_key=key,requested_qty=3,applied_qty=0,applied_notional=Decimal(0),
                priced_qty=0,price_status="PRICE_PENDING",settlement_status="QUANTITY_PENDING")
            ev_values=dict(**scope_fields,evidence_id=eid,settlement_key=key,broker_order_no=partial_obs.broker_order_no,
                evidence_type=partial_obs.evidence_type,evidence_digest=partial_obs.evidence_digest,
                confirmed_cumulative_qty=1,execution_price=partial_obs.execution_price,execution_qty=partial_obs.execution_qty)
            with self.engine.begin() as c:c.execute(applications.insert().values(**app_values))
            with self.assertRaises(SettlementConflict):m.receipts.drain_sell(rr)
            with self.engine.begin() as c:
                self.assertEqual(("PENDING",0),(one(c,self.g.receipts,digest=rr)["state"],one(c,applications,settlement_key=key)["applied_qty"]))
                self.assertIsNone(one(c,evidence,evidence_id=eid))
                c.execute(evidence.insert().values(**ev_values))
            with self.assertRaises(SettlementConflict):m.receipts.drain_sell(rr)
            with self.engine.begin() as c:
                self.assertEqual(("PENDING",0),(one(c,self.g.receipts,digest=rr)["state"],one(c,applications,settlement_key=key)["applied_qty"]))
                self.assertEqual(1,one(c,evidence,evidence_id=eid)["confirmed_cumulative_qty"])
                c.execute(evidence.delete().where(evidence.c.evidence_id==eid))
                c.execute(applications.delete().where(applications.c.settlement_key==key))
            self.assertEqual(before_partial,self.exact_snapshot())
            self.retry_state(state="IN_FLIGHT",total=2,remaining=3,active=SPEC.attempt,attempt_state="ACKED",filled=0,authoritative=True)
            self.assertEqual("APPLIED",m.receipts.drain_sell(rr));self.assertEqual("APPLIED",m.receipts.drain_sell(rr))
            # Actual coherent existing partial economics + PENDING receipt
            # must not silently promote through the native duplicate replay.
            with self.engine.begin() as c:
                exact_app=one(c,applications,settlement_key=key)
                exact_partial=one(c,self.g.receipts,digest=rr)
                c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==rr).values(state="PENDING"))
            with self.assertRaisesRegex(SettlementConflict,"FIXTURE_SELECTED_RETRY_PENDING_REPLAY_UNPROVEN"):
                m.receipts.drain_sell(rr)
            with self.engine.begin() as c:
                self.assertEqual(dict(exact_app),dict(one(c,applications,settlement_key=key)))
                self.assertEqual(dict(exact_partial)|{"state":"PENDING"},dict(one(c,self.g.receipts,digest=rr)))
                c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==rr).values(state="APPLIED"))
            self.retry_state(state="PARTIALLY_SATISFIED",total=3,remaining=2,active=SPEC.attempt,
                attempt_state="PARTIALLY_FILLED",filled=1,authoritative=True)
            h=self.custody()
            self.assertEqual((2,2,True),(h["holding"],h["orderable"],h["uncertain"]))
            cap2=FillCapture(rr,book,ack,self.now,h["snapshot_id"],h["revision"])
            self.assertEqual("FIXTURE_SECOND_CANCEL_TERMINAL_UNPROVEN",m.read_remainder().status)
            # Independently retain new complete synthetic cancellation book
            # from a fresh one-time fake response, not the old source digest.
            self.now+=timedelta(seconds=3)
            parent=book.rows[-1]|{"rmn_qty":"0","cncl_cfrm_qty":"2","cnc_cfrm_qty":"2","cncl_yn":"Y"}
            child=parent|{"odno":SECOND_CHILD,"orgn_odno":SPEC.odno,"ord_qty":"2","tot_ccld_qty":"0","tot_ccld_amt":"0","avg_prvs":"0",
                "ord_tmd":(self.now-timedelta(seconds=1)).astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S")}
            raw=dict(scope=dict(market="KR",account=e.identity.account_id,epoch=self.scope.epoch,trade_date=self.scope.trading_date.isoformat()),
                query_id=SECOND_QUERY,complete=True,all_symbols=True,all_sides=True,all_statuses=True,
                all_exchanges=True,fixture_only=True,pages=[dict(page=1,continuation="END",rows=list(book.rows[:-1])+[parent,child])])
            source_reader=Mock(return_value=dump(raw).encode("utf-8"))
            source=m.capture_cancel(cap2,read_book=source_reader)
            source_reader.assert_called_once_with(scope=self.scope,symbol=self.symbol,all_exchanges=True)
            with self.engine.connect() as c:local_ack=one(c,self.g.ack_bindings,attempt_id=SPEC.attempt)
            proof=m.cancel_proof(cap2,source,local_ack)
            self.assertEqual("FIXTURE_ORDINAL2_CANCEL_UNSUPPORTED",IsolatedCancelRecovery(self.g).apply(
                identity=e.identity,symbol=self.symbol,attempt_id=SPEC.attempt,proof=proof))
        # Actual original generic native cancellation base0: same verified
        # raw proof and APPLIED second partial, original claim aggregate3,
        # conflict before terminal commit. Exact whole snapshot rolls back.
        before=self.exact_snapshot();record=self.g.claims.record_observation;seen=[]
        def actual_record(identity,**kw):
            r=record(identity,**kw)
            if kw.get("attempt_id")==SPEC.attempt:
                seen.append((r.cumulative_filled_qty,r.remaining_target_qty,r.active_attempt_id,r.action_state))
            return r
        with patch.object(self.g.claims,"record_observation",side_effect=actual_record):
            with self.assertRaisesRegex(RuntimeError,"native terminal claim state unproven"):
                IsolatedCancelRecovery(self.g).apply(identity=e.identity,symbol=self.symbol,attempt_id=SPEC.attempt,proof=proof)
        self.assertEqual([(3,2,None,"PARTIALLY_SATISFIED")],seen)
        self.assertEqual(before,self.exact_snapshot())
        self.retry_state(state="PARTIALLY_SATISFIED",total=3,remaining=2,active=SPEC.attempt,
            attempt_state="PARTIALLY_FILLED",filled=1,authoritative=True)
        with m.installed():
            # Coherent raw-source mutation (retained fixture changed too) is
            # revalidated against exact second ACK/partial and prior rows.
            def mutate(fn):
                raw=json.loads(source.raw_pages_json);fn(raw);text=dump(raw)
                return replace(source,raw_pages_json=text,raw_pages_digest=hash_text(text))
            cases=[
                mutate(lambda x:x["pages"][0]["rows"][-2].update(cnc_cfrm_qty="1")),
                mutate(lambda x:x["pages"][0]["rows"][-1].update(orgn_odno="0000000777")),
                mutate(lambda x:x["pages"][0]["rows"][-1].update(odno=SPEC.odno)),
                mutate(lambda x:x["pages"][0]["rows"][-1].update(odno="0000000777",pdno="000660")),
                mutate(lambda x:x["pages"][0]["rows"][-1].update(tot_ccld_qty="1")),
                mutate(lambda x:x["pages"][0]["rows"][-1].update(avg_prvs="1")),
                mutate(lambda x:x["pages"][0]["rows"][-1].update(ord_dvsn_cd="00")),
                mutate(lambda x:x["pages"][0]["rows"].pop(0)),
                mutate(lambda x:x["pages"][0]["rows"].append(dict(x["pages"][0]["rows"][-1]))),
                mutate(lambda x:x.update(all_exchanges=False)),
                mutate(lambda x:x["pages"][0].update(continuation="MORE"))]
            for bad in cases:
                m.cancel2=bad
                self.assertEqual("FIXTURE_SECOND_CANCEL_SOURCE_UNPROVEN",m.apply_cancel(cap2,bad))
                self.assertEqual(before,self.exact_snapshot())
            m.cancel2=source
            # Actual old novel observation must fence second cancellation as
            # well as preIO. This adversarial claim-only mutation is restored.
            with self.engine.begin() as c:
                old_action=one(c,self.g.actions,action_key=e.identity.action_key)
                old_attempt=one(c,self.g.attempts,attempt_id=ATTEMPT)
                self.g.claims.record_observation(e.identity,attempt_id=ATTEMPT,state="PARTIALLY_FILLED",
                    cumulative_filled_qty=3,authoritative=True,_conn=c)
                self.assertEqual("UNCERTAIN",one(c,self.g.actions,action_key=e.identity.action_key)["action_state"])
            self.assertEqual("FIXTURE_SECOND_CANCEL_SOURCE_UNPROVEN",m.apply_cancel(cap2,source))
            with self.engine.begin() as c:
                c.execute(self.g.actions.update().where(self.g.actions.c.action_key==e.identity.action_key).values(**dict(old_action)))
                c.execute(self.g.attempts.update().where(self.g.attempts.c.attempt_id==ATTEMPT).values(**dict(old_attempt)))
                c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==rr).values(state="PENDING"))
            self.assertEqual("FIXTURE_SECOND_CANCEL_SOURCE_UNPROVEN",m.apply_cancel(cap2,source))
            with self.engine.begin() as c:
                c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==rr).values(state="APPLIED"))
                old_side=one(c,m.prior.cancel_source,attempt_id=ATTEMPT)
                body=json.loads(old_side["body"]);body["source"]["query_id"]="coherent-wrong-prior-terminal"
                c.execute(m.prior.cancel_source.update().values(body=dump(body),digest=digest(body)))
            self.assertEqual("FIXTURE_SECOND_CANCEL_SOURCE_UNPROVEN",m.apply_cancel(cap2,source))
            with self.engine.begin() as c:
                c.execute(m.prior.cancel_source.update().values(body=old_side["body"],digest=old_side["digest"]))
                c.execute(self.g.dispatch_journal.insert().values(attempt_id="fixture-orphan-second-cancel",
                    token_digest="e"*64,action_key="e"*64,writer_term=1,snapshot_id="unmatched",status="POSSIBLE_SEND",kr_native_intent=None))
            self.assertEqual("FIXTURE_SECOND_CANCEL_SOURCE_UNPROVEN",m.apply_cancel(cap2,source))
            with self.engine.begin() as c:c.execute(self.g.dispatch_journal.delete().where(
                self.g.dispatch_journal.c.attempt_id=="fixture-orphan-second-cancel"))
            self.assertEqual(before,self.exact_snapshot())
            # Actual old and second APPLIED economic evidence are mandatory
            # under the same selected cancellation proof, not raw only.
            with self.engine.connect() as c:
                _,_,old_obs,_,_=_decode_sell_receipt(one(c,self.g.receipts,digest=cap1.receipt),cap1.receipt)
            for ev_id in (_evidence_id(old_obs),eid):
                with self.engine.begin() as c:
                    exact=one(c,evidence,evidence_id=ev_id)
                    c.execute(evidence.update().where(evidence.c.evidence_id==ev_id).values(execution_qty=99))
                self.assertEqual("FIXTURE_SECOND_CANCEL_SOURCE_UNPROVEN",m.apply_cancel(cap2,source))
                with self.engine.begin() as c:c.execute(evidence.update().where(evidence.c.evidence_id==ev_id).values(**dict(exact)))
                self.assertEqual(before,self.exact_snapshot())
            with self.engine.begin() as c:
                exact=one(c,applications,settlement_key=key)
                c.execute(applications.update().where(applications.c.settlement_key==key).values(applied_notional=Decimal(27)))
            self.assertEqual("FIXTURE_SECOND_CANCEL_SOURCE_UNPROVEN",m.apply_cancel(cap2,source))
            with self.engine.begin() as c:c.execute(applications.update().where(applications.c.settlement_key==key).values(**dict(exact)))
            self.assertEqual(before,self.exact_snapshot())
            for phase in ("AFTER_SIDECAR","BEFORE_ORIGINAL_COMMIT"):
                faults=[]
                def fail(p):
                    faults.append(p)
                    if p==phase:raise RuntimeError("fixture ordinal2 cancel rollback "+phase)
                with self.assertRaisesRegex(RuntimeError,"fixture ordinal2 cancel rollback "+phase):m.apply_cancel(cap2,source,fault=fail)
                self.assertIn(phase,faults);self.assertEqual(before,self.exact_snapshot())
            self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",m.apply_cancel(cap2,source))
            with self.engine.connect() as c:
                a=one(c,self.g.actions,action_key=e.identity.action_key);t=one(c,self.g.attempts,attempt_id=SPEC.attempt)
                r=one(c,self.g.reservations,attempt_id=SPEC.attempt)
            self.assertEqual((5,2,3,2,None,"PARTIALLY_SATISFIED"),(a["target_qty"],a["filled_qty_before_attempt"],
                a["cumulative_filled_qty"],a["remaining_target_qty"],a["active_attempt_id"],a["action_state"]))
            self.assertEqual(("CANCELLED_PARTIAL_FILL",1,True,True,1),(t["attempt_state"],t["cumulative_filled_qty"],t["authoritative"],r["terminal"],r["filled"]))
            self.assertEqual((2,True,cap2.revision+1),(self.custody()["holding"],self.custody()["uncertain"],self.custody()["revision"]))
            self.assertEqual((2,1),(self.count(self.g.cancel_proofs),self.count(m.cancel_sidecar)))
            self.assertEqual("FIXTURE_SECOND_CANCEL_SOURCE_UNPROVEN",m.apply_cancel(cap2,source))
            self.assertEqual("FIXTURE_SECOND_CANCEL_TERMINAL_UNPROVEN",m.read_remainder().status)
            m.balance=self.fresh(2)
            audit=m.read_remainder()
            self.assertEqual(("REMAINDER_AUDIT_ONLY",3,2,2,False,False),
                (audit.status,audit.confirmed_stage_fill,audit.remaining_target,audit.diagnostic_qty,audit.order_authorized,audit.stage_completed))
            with self.engine.begin() as c:
                root,first,second,sp,act,custody=m.remaining_evidence(c)
                self.assertEqual((MODE,3,1,2,Decimal(26)),(sp.attempt_mode,second.requested_qty,second.filled_qty,second.cancel.cancelled,second.cumulative_notional))
                generic=audit_continuation(root=root,legs=(first,second),action=act,custody=custody,
                    verify_root=lambda *_:True,verify_attempt=lambda *_:True,verify_current=lambda *_:True)
                self.assertNotEqual("REMAINDER_AUDIT_ONLY",generic.status)
                def pure(p,leg=second,actual=lambda *_:True,legs=None):
                    return audit_kr_native_second_cancelled_terminal_fixture(root=root,legs=legs or (first,leg),action=act,custody=custody,
                        second_proof=p,verify_root=lambda *_:True,verify_attempt=lambda *_:True,verify_current=lambda *_:True,
                        verify_actual_second_proof=actual)
                for bad in (replace(sp,attempt_mode="FULL_ONLY_WRONG"),replace(sp,writer_term=True),replace(sp,qty=3.0)):
                    forged=replace(second,stage_proof_digest=kr_proof_digest(bad.payload()))
                    self.assertNotEqual("REMAINDER_AUDIT_ONLY",pure(bad,forged).status)
                self.assertNotEqual("REMAINDER_AUDIT_ONLY",pure(sp.payload()).status)
                self.assertNotEqual("REMAINDER_AUDIT_ONLY",pure(sp,actual=lambda *_:False).status)
                self.assertNotEqual("REMAINDER_AUDIT_ONLY",pure(sp,legs=(first,second,second)).status)
                stock=read_stage_ledger(c,self.g,scope=self.scope,symbol=self.symbol,cycle=e.identity.lifecycle_id,
                    native_lifecycle=self.fixture_native_lifecycle,portfolio_epoch="portfolio-A",contract_sha=self.base["sha256"],
                    outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events,include_runner=True)
                self.assertNotEqual("KR_NATIVE_STAGE_LEDGER_VERIFIED",stock.status)
                self.assertEqual([("BUY",10,Decimal(250)),("SELL",1,Decimal(26)),("SELL",2,Decimal(52)),("SELL",5,Decimal(120))],
                    sorted(c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all()))
            self.assertEqual("FIXTURE_SELECTED_ORDINAL2_ONLY",self.g.reserve_sell(scope=self.scope,identity=e.identity,symbol=self.symbol,
                attempt_id="third-unsupported",client_order_key="third-unsupported",qty=2,writer_term=1,
                custody_snapshot_id=self.custody()["snapshot_id"],verified_fresh_custody=True).status)
            self.assertFalse(self.g.claims.acquire(e.identity,attempt_id="third-unsupported",requested_qty=2,
                client_order_key="third-unsupported",fresh_validation=True,allow_partial_retry=False).acquired)
        self.assertEqual(["a","stop",ATTEMPT,SPEC.attempt],self.transport.requests)
        self.assertEqual((3,4,1,1),(self.count(self.g.actions),self.count(self.g.attempts),self.cutoff_reader.call_count,source_reader.call_count))
        print("KR_TP1_SECOND_PARTIAL_CANCEL_NATIVE_FIXTURE",json.dumps(dict(first_target=5,first_filled=2,first_cancelled=3,
            second_requested=3,second_filled=1,second_cancelled=2,aggregate_filled=3,remaining_target=2,current_holding=2,
            original_generic_cancel_base0_rollback=True,selected_verified_base2=True,partial_existing_insert_fenced=True,partial_pending_replay_denied=True,economic_tamper_denied=True,cancel_sidecar_fault_rollbacks=2,
            raw_source_negatives=len(cases),actual_candidate_fake_posts=2,third_attempts=0,real_orders=0,order_authorized=False,
            stage_authorized=False),sort_keys=True))
