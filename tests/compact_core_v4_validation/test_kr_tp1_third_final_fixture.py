"""Actual two canceled KR legs -> final2, same root, isolated mock only."""
from dataclasses import replace
from datetime import datetime,timedelta
from decimal import Decimal
from unittest.mock import patch,Mock
from zoneinfo import ZoneInfo
import json
import sqlalchemy as sa
from test_kr_tp1_second_partial_cancel_fixture import KRActualSecondPartialCancel
from kr_tp1_selected_retry_fixture import SPEC
from kr_tp1_second_partial_cancel_fixture import SECOND_CHILD
from kr_tp1_third_final_fixture import KRThirdFinalFixture,THIRD_SPEC,KIND,MODE,QUERY
from kr_tp1_selected_cancel_fixture import ATTEMPT,FillCapture,one
from kr_tp1_selective_fake_execution_fixture import TypedFixtureSettlement
from tp1_common_orderless_continuation import dump,digest,hash_text,audit_continuation,audit_kr_native_third_full_terminal_fixture
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
from trader.compact_core_v4.kr_tp_stage_ledger import read_stage_ledger
from trader.compact_core_v4.settlement_inbox import _decode_sell_receipt
from trader.settlement.core import SettlementConflict,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence

class KRActualThirdFinal(KRActualSecondPartialCancel):
    def tearDown(self):
        if hasattr(self,"third"):self.third.meta.drop_all(self.engine)
        super().tearDown()

    def exact_third_snapshot(self):
        before=self.exact_snapshot()
        with self.engine.connect() as c:
            return before+((self.third.bindings.name,tuple(sorted((dict(x) for x in c.execute(sa.select(self.third.bindings)).mappings()),key=repr))),)

    def third_sources(self,m,qty,mark):
        with self.engine.connect() as c:j=one(c,self.g.dispatch_journal,attempt_id=THIRD_SPEC.attempt)
        submitted=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"])
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            submitted+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":THIRD_SPEC.odno}})
        row=dict(pdno=self.symbol,ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="01",ord_dvsn_cd="01",
            ord_qty=str(qty),tot_ccld_qty=str(qty),tot_ccld_amt=str(qty*mark),avg_prvs=str(mark),
            odno=THIRD_SPEC.odno,ord_tmd=submitted.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),
            market="J",rmn_qty="0",cncl_cfrm_qty="0",rjct_qty="0")
        rows=tuple(m.cutoff.rows)+(row,)
        book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",True,True,
            "fixture-native-ordinal3-terminal-full-distinct",1,rows,raw_rows_digest(rows))
        return ack,book


    def fixture_third(self,mark=26):
        # Execute the exact preceding independently green native fixture
        # verbatim; keep every original source and terminal economic row.
        super().test_actual_second_partial_cancel_base0_rollback_base2_orderless_only()
        second=self.retry;e=self.executor
        claim,hp,snapshot=self.current_price(mark,mark+1,12359,2)
        self.third=KRThirdFinalFixture(second)
        cap=second.partial_cap;source=second.cancel2
        parent=cap.book.rows[-1]|{"rmn_qty":"0","cncl_cfrm_qty":"2","cnc_cfrm_qty":"2","cncl_yn":"Y"}
        child=parent|{"odno":SECOND_CHILD,"orgn_odno":SPEC.odno,"ord_qty":"2","tot_ccld_qty":"0",
            "tot_ccld_amt":"0","avg_prvs":"0",
            "ord_tmd":(source.observed_at-timedelta(seconds=1)).astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S")}
        raw=dict(scope=dict(market="KR",account=e.identity.account_id,epoch=self.scope.epoch,trade_date=self.scope.trading_date.isoformat()),
            query_id=QUERY,complete=True,all_symbols=True,all_sides=True,all_statuses=True,
            all_exchanges=True,fixture_only=True,pages=[dict(page=1,continuation="END",rows=list(cap.book.rows[:-1])+[parent,child])])
        reader=Mock(return_value=dump(raw).encode("utf-8"))
        cutoff=self.third.capture_cutoff(claim,read_book=reader)
        reader.assert_called_once_with(scope=self.scope,symbol=self.symbol,all_exchanges=True)
        return claim,hp,snapshot,cutoff,reader

    def third_state(self,*,a_state,total,remaining,active,t_state,fill,auth):
        m=self.third;e=self.executor
        with self.engine.connect() as c:
            a=one(c,self.g.actions,action_key=e.identity.action_key)
            t=one(c,self.g.attempts,attempt_id=THIRD_SPEC.attempt)
            r=one(c,self.g.reservations,attempt_id=THIRD_SPEC.attempt)
            old1=one(c,self.g.attempts,attempt_id=ATTEMPT);old2=one(c,self.g.attempts,attempt_id=SPEC.attempt)
        self.assertEqual((5,3,a_state,total,remaining,active),(a["target_qty"],a["filled_qty_before_attempt"],
            a["action_state"],a["cumulative_filled_qty"],a["remaining_target_qty"],a["active_attempt_id"]))
        self.assertEqual((3,2,THIRD_SPEC.client,t_state,fill,auth),(t["attempt_no"],t["requested_qty"],t["client_order_key"],
            t["attempt_state"],t["cumulative_filled_qty"],t["authoritative"]))
        self.assertEqual((2,"CANCELLED_PARTIAL_FILL",1,"CANCELLED_PARTIAL_FILL"),
            (old1["cumulative_filled_qty"],old1["attempt_state"],old2["cumulative_filled_qty"],old2["attempt_state"]))
        self.assertEqual((2,0 if fill is None else fill,t_state=="FILLED"),(r["requested"],r["filled"],r["terminal"]))

    def test_actual_third_final_base0_rollback_verified_base3_no_fourth(self):
        claim,hp,snapshot,cutoff,reader=self.fixture_third();m=self.third;e=self.executor
        with m.installed():
            direct=dict(scope=self.scope,identity=e.identity,symbol=self.symbol,attempt_id=THIRD_SPEC.attempt,
                client_order_key=THIRD_SPEC.client,qty=2,writer_term=1,custody_snapshot_id=snapshot,verified_fresh_custody=True)
            self.assertEqual("FIXTURE_SELECTED_ORDINAL3_ONLY",self.g.reserve_sell(**direct).status)
            self.assertFalse(self.g.claims.acquire(e.identity,attempt_id=THIRD_SPEC.attempt,requested_qty=2,
                client_order_key=THIRD_SPEC.client,fresh_validation=True,allow_partial_retry=False).acquired)
            alias=replace(e.identity,market=" kr ",strategy_owner="pb1",account_id=" "+e.identity.account_id+" ",
                action=e.identity.action.lower(),lifecycle_id=" "+e.identity.lifecycle_id+" ")
            self.assertEqual(e.identity.action_key,alias.action_key)
            for candidate in (alias,replace(e.identity,trade_date=e.identity.trade_date-timedelta(days=1))):
                self.assertFalse(self.g.claims.acquire(candidate,attempt_id="alias-third",requested_qty=2,
                    client_order_key="alias-third",fresh_validation=True,allow_partial_retry=False).acquired)
                with self.engine.begin() as c:
                    self.assertFalse(self.g.claims.acquire(candidate,attempt_id="alias-third",requested_qty=2,
                        client_order_key="alias-third",fresh_validation=True,allow_partial_retry=False,_conn=c).acquired)
                self.assertEqual("FIXTURE_SELECTED_ORDINAL3_ONLY",self.g.reserve_sell(**(direct|{"identity":candidate})).status)
            self.assertEqual("FIXTURE_RETRY_NATIVE_PRIORITY_OR_THRESHOLD:KR_OTHER_NATIVE_PROTECTION_ROUTE_REQUIRED",
                m.reserve(claim,hp,snapshot,other=True).status)
            raw=json.loads(cutoff.raw_pages_json);raw["pages"][0]["rows"].pop(-1);changed=dump(raw)
            for bad in (replace(cutoff,raw_pages_digest="e"*64),replace(cutoff,raw_pages_json=changed,raw_pages_digest=hash_text(changed)),
                replace(cutoff,prior_first_terminal_chain="f"*64),replace(cutoff,observed_at=m.cancel.observed_at)):
                m.cutoff=bad
                self.assertEqual("FIXTURE_SELECTED_RETRY_UNPROVEN",m.reserve(claim,hp,snapshot).status)
            m.cutoff=cutoff
            side=m.second.cancel_sidecar
            with self.engine.begin() as c:
                old=one(c,side,attempt_id=SPEC.attempt)
                c.execute(side.update().where(side.c.attempt_id==SPEC.attempt).values(digest="e"*64))
            self.assertEqual("FIXTURE_SELECTED_RETRY_UNPROVEN",m.reserve(claim,hp,snapshot).status)
            with self.engine.begin() as c:c.execute(side.update().where(side.c.attempt_id==SPEC.attempt).values(**dict(old)))
            before=self.exact_third_snapshot()
            def fail():raise RuntimeError("fixture ordinal3 binding rollback")
            with self.assertRaisesRegex(RuntimeError,"fixture ordinal3 binding rollback"):m.reserve(claim,hp,snapshot,fault=fail)
            self.assertEqual(before,self.exact_third_snapshot())
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",m.reserve(claim,hp,snapshot).status)
            self.third_state(a_state="IN_FLIGHT",total=None,remaining=None,active=THIRD_SPEC.attempt,t_state="CREATED",fill=None,auth=False)
            with self.engine.connect() as c:
                p=one(c,self.rt._sell.outcomes,attempt_id=THIRD_SPEC.attempt)["native_kr_proof"]
                side3=one(c,m.bindings,attempt_id=THIRD_SPEC.attempt)
                a=one(c,self.g.actions,action_key=e.identity.action_key)
                prior=one(c,self.g.attempts,attempt_id=SPEC.attempt)
            self.assertEqual((KIND,MODE,3,5,2,3,2,1,1,self.base["sha256"]),
                (p["kind"],p["attempt_mode"],p["ordinal"],p["root_target_qty"],p["qty"],p["prior_fill"],
                p["prior_first_fill"],p["prior_second_fill"],p["legacy_proposal"]["qty"],p["contract_sha"]))
            with self.engine.begin() as c:
                m.locked(c);v=m.local_retry(c)
                with self.assertRaises(ValueError):
                    with m.second.exact_third_prior(c,v["a"],v["own"]+[(self.g.dispatch_journal,"attempt_id","unverified-foreign")]):
                        self.fail("foreign projection entered")
            # Coherent late prior quantity changes must block preIO.
            with self.engine.begin() as c:
                self.g.claims.record_observation(e.identity,attempt_id=SPEC.attempt,state="PARTIALLY_FILLED",
                    cumulative_filled_qty=2,authoritative=True,_conn=c)
            self.assertIsNone(m.preio.arm_selected(THIRD_SPEC.attempt,snapshot))
            with self.engine.begin() as c:
                c.execute(self.g.actions.update().where(self.g.actions.c.action_key==e.identity.action_key).values(**dict(a)))
                c.execute(self.g.attempts.update().where(self.g.attempts.c.attempt_id==SPEC.attempt).values(**dict(prior)))
                c.execute(m.bindings.delete().where(m.bindings.c.attempt_id==THIRD_SPEC.attempt))
            self.assertIsNone(m.preio.arm_selected(THIRD_SPEC.attempt,snapshot))
            with self.engine.begin() as c:c.execute(m.bindings.insert().values(**dict(side3)))
            orphan=dict(attempt_id="fixture-third-orphan",token_digest="e"*64,action_key="e"*64,writer_term=1,
                snapshot_id="unmatched",status="POSSIBLE_SEND",kr_native_intent=None)
            with self.engine.begin() as c:c.execute(self.g.dispatch_journal.insert().values(**orphan))
            self.assertIsNone(m.preio.arm_selected(THIRD_SPEC.attempt,snapshot))
            with self.engine.begin() as c:c.execute(self.g.dispatch_journal.delete().where(self.g.dispatch_journal.c.attempt_id==orphan["attempt_id"]))
            self.assertIsNone(self.rt.arm_sell(identity=e.identity,symbol=self.symbol,attempt_id=THIRD_SPEC.attempt,writer_term=1,
                custody_snapshot_id=snapshot,verified_fresh_quote=True))
            admission=m.admission;self.assertIsNotNone(admission);m.admission=None
            self.assertIsNone(m.preio.arm_selected(THIRD_SPEC.attempt,snapshot))
            m.admission=admission
            permit=m.preio.arm_selected(THIRD_SPEC.attempt,snapshot);self.assertIsNotNone(permit)
            self.third_state(a_state="UNCERTAIN",total=None,remaining=None,active=THIRD_SPEC.attempt,t_state="UNRESOLVED",fill=None,auth=False)
            self.assertEqual("FIXTURE_DEDICATED_DISPATCH_ONLY",m.preio.dispatch_fake(permit,self.transport,verified_fresh_quote=True))
            self.assertEqual("FAKE_ACK_OBSERVED",m.preio.dispatch_selected(permit,self.transport))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",m.preio.dispatch_selected(permit,self.transport))
            ack,book=self.third_sources(m,2,26);m.acks[THIRD_SPEC.stage]=ack;m.books[THIRD_SPEC.stage]=book
            bound=dict(identity=e.identity,symbol=self.symbol,attempt_id=THIRD_SPEC.attempt,client_key=THIRD_SPEC.client)
            with self.assertRaisesRegex(SettlementConflict,"FIXTURE_THIRD_ACK_CONTEXT_UNPROVEN"):
                m.receipts.sell.bind_kr_original_ack(**bound,receipt=ack)
            # A known contradictory earlier claim before ACK must not be
            # normalized by original record_observation(ACKED).
            with self.engine.begin() as c:
                unres=one(c,self.g.actions,action_key=e.identity.action_key)
                old2=one(c,self.g.attempts,attempt_id=SPEC.attempt)
                self.g.claims.record_observation(e.identity,attempt_id=SPEC.attempt,state="PARTIALLY_FILLED",
                    cumulative_filled_qty=2,authoritative=True,_conn=c)
            with self.assertRaises(SettlementConflict):m.receipts.bind_sell_ack(**bound,receipt=ack)
            with self.engine.begin() as c:
                self.assertIsNone(one(c,self.g.ack_bindings,attempt_id=THIRD_SPEC.attempt))
                c.execute(self.g.actions.update().where(self.g.actions.c.action_key==e.identity.action_key).values(**dict(unres)))
                c.execute(self.g.attempts.update().where(self.g.attempts.c.attempt_id==SPEC.attempt).values(**dict(old2)))
                # A damaged prior raw proof alone cannot erase the genuine
                # original own ACK with still-exact 2+1 prior claim state.
                c.execute(side.update().where(side.c.attempt_id==SPEC.attempt).values(digest="e"*64))
            self.assertEqual("ACK_BOUND_NO_DISPATCH",m.receipts.bind_sell_ack(**bound,receipt=ack))
            self.third_state(a_state="IN_FLIGHT",total=3,remaining=2,active=THIRD_SPEC.attempt,t_state="ACKED",fill=0,auth=True)
            with self.engine.begin() as c:
                c.execute(side.update().where(side.c.attempt_id==SPEC.attempt).values(**dict(old)))
                a_before=one(c,self.g.actions,action_key=e.identity.action_key)
                t_before=one(c,self.g.attempts,attempt_id=SPEC.attempt)
                self.g.claims.record_observation(e.identity,attempt_id=SPEC.attempt,state="PARTIALLY_FILLED",
                    cumulative_filled_qty=2,authoritative=True,_conn=c)
                late_action=one(c,self.g.actions,action_key=e.identity.action_key)
                late_old=one(c,self.g.attempts,attempt_id=SPEC.attempt)
            self.assertEqual("UNCERTAIN",late_action["action_state"])
            self.now+=timedelta(seconds=2)
            with self.assertRaisesRegex(SettlementConflict,"FIXTURE_THIRD_RECEIVE_CONTEXT_UNPROVEN"):
                m.receipts.sell.receive(identity=e.identity,symbol=self.symbol,attempt_id=THIRD_SPEC.attempt,
                    observation=None,authoritative_fill=True)
            rr=m.receipts.receive_sell(**bound,broker_order_no=THIRD_SPEC.odno,book=book)
            # Receipt retention changes no claim aggregate; actual economic
            # application remains prohibited while the old novel fill exists.
            with self.assertRaises(SettlementConflict):m.receipts.drain_sell(rr)
            with self.engine.begin() as c:
                self.assertEqual(dict(late_action),dict(one(c,self.g.actions,action_key=e.identity.action_key)))
                self.assertEqual(dict(late_old),dict(one(c,self.g.attempts,attempt_id=SPEC.attempt)))
                self.assertEqual("PENDING",one(c,self.g.receipts,digest=rr)["state"])
                c.execute(self.g.actions.update().where(self.g.actions.c.action_key==e.identity.action_key).values(**dict(a_before)))
                c.execute(self.g.attempts.update().where(self.g.attempts.c.attempt_id==SPEC.attempt).values(**dict(t_before)))
            with self.engine.connect() as c:
                rec=one(c,self.g.receipts,digest=rr);_,_,obs,_,_=_decode_sell_receipt(rec,rr)
            key=canonical_settlement_key(obs);eid=_evidence_id(obs);before=self.exact_third_snapshot()
            selected=m.receipts.sell;m.receipts.sell=TypedFixtureSettlement(m)
            record=self.g.claims.record_observation;seen=[]
            def actual_record(identity,**kw):
                result=record(identity,**kw)
                if kw.get("attempt_id")==THIRD_SPEC.attempt:
                    seen.append((result.cumulative_filled_qty,result.action_state,result.active_attempt_id))
                return result
            try:
                with patch.object(self.g.claims,"record_observation",side_effect=actual_record):
                    with self.assertRaisesRegex(SettlementConflict,"ISOLATED_NATIVE_CLAIM_DELTA_CONFLICT"):
                        m.receipts.drain_sell(rr)
            finally:m.receipts.sell=selected
            self.assertEqual([(5,"SATISFIED",None)],seen)
            self.assertEqual(before,self.exact_third_snapshot())
            # Missing second cancel or orphan previous receipt must also
            # deny actual economic apply, never discard authentic PENDING.
            with self.engine.begin() as c:c.execute(side.update().where(side.c.attempt_id==SPEC.attempt).values(digest="e"*64))
            with self.assertRaises(SettlementConflict):m.receipts.drain_sell(rr)
            with self.engine.begin() as c:c.execute(side.update().where(side.c.attempt_id==SPEC.attempt).values(**dict(old)))
            self.assertEqual(before,self.exact_third_snapshot())
            fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
                "client_order_key","broker_trade_date","exchange","side","currency")
            scope={f:getattr(obs,f) for f in fields}
            av=dict(**scope,settlement_key=key,requested_qty=2,applied_qty=0,applied_notional=Decimal(0),
                priced_qty=0,price_status="PRICE_PENDING",settlement_status="QUANTITY_PENDING")
            ev=dict(**scope,evidence_id=eid,settlement_key=key,broker_order_no=obs.broker_order_no,
                evidence_type=obs.evidence_type,evidence_digest=obs.evidence_digest,confirmed_cumulative_qty=2,
                execution_price=obs.execution_price,execution_qty=obs.execution_qty)
            with self.engine.begin() as c:c.execute(applications.insert().values(**av))
            with self.assertRaises(SettlementConflict):m.receipts.drain_sell(rr)
            with self.engine.begin() as c:c.execute(evidence.insert().values(**ev))
            with self.assertRaises(SettlementConflict):m.receipts.drain_sell(rr)
            with self.engine.begin() as c:
                c.execute(evidence.delete().where(evidence.c.evidence_id==eid));c.execute(applications.delete().where(applications.c.settlement_key==key))
            self.assertEqual(before,self.exact_third_snapshot())
            import trader.compact_core_v4.settlement_inbox as native
            atomic=native.settle_atomic;faults=[]
            def fault_atomic(engine,observation,apply,**kw):
                final=kw["finalize_receipt"]
                def fault(c,actual,replayed):
                    self.assertFalse(replayed)
                    a=one(c,self.g.actions,action_key=e.identity.action_key);app=one(c,applications,settlement_key=key)
                    self.assertEqual((5,0,2,Decimal(52)),(a["cumulative_filled_qty"],a["remaining_target_qty"],app["applied_qty"],app["applied_notional"]))
                    final(c,actual,replayed);faults.append(True)
                    raise RuntimeError("fixture ordinal3 native finalizer rollback")
                return atomic(engine,observation,apply,**(kw|{"finalize_receipt":fault}))
            with patch.object(native,"settle_atomic",side_effect=fault_atomic):
                with self.assertRaisesRegex(RuntimeError,"fixture ordinal3 native finalizer rollback"):m.receipts.drain_sell(rr)
            self.assertEqual([True],faults);self.assertEqual(before,self.exact_third_snapshot())
            self.assertEqual("APPLIED",m.receipts.drain_sell(rr));self.assertEqual("APPLIED",m.receipts.drain_sell(rr))
            with self.engine.begin() as c:
                c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==rr).values(state="PENDING"))
            with self.assertRaisesRegex(SettlementConflict,"FIXTURE_SELECTED_RETRY_PENDING_REPLAY_UNPROVEN"):m.receipts.drain_sell(rr)
            with self.engine.begin() as c:
                self.assertEqual("PENDING",one(c,self.g.receipts,digest=rr)["state"])
                c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==rr).values(state="APPLIED"))
            self.third_state(a_state="SATISFIED",total=5,remaining=0,active=None,t_state="FILLED",fill=2,auth=True)
            h=self.custody();self.assertEqual((0,True),(h["holding"],h["uncertain"]))
            m.closed[THIRD_SPEC.stage]=FillCapture(rr,book,ack,self.now,h["snapshot_id"],h["revision"])
            self.assertNotEqual("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",m.read_terminal().status)
            m.balance=self.fresh(0)
            result=m.read_terminal()
            self.assertEqual(("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",5,0,0,False,False),
                (result.status,result.confirmed_stage_fill,result.remaining_target,result.diagnostic_qty,result.order_authorized,result.stage_completed))
            with self.engine.begin() as c:
                root,first,second,third,sp,tp,act,custody=m.terminal_evidence(c)
                def pure(proof,leg=third,*,current=custody,legs=None,actual=lambda *_:True):
                    return audit_kr_native_third_full_terminal_fixture(root=root,legs=legs or (first,second,leg),action=act,custody=current,
                        second_proof=sp,third_proof=proof,verify_root=lambda *_:True,verify_attempt=lambda *_:True,verify_current=lambda *_:True,
                        verify_actual_second_proof=lambda *_:True,verify_actual_third_proof=actual)
                for bad in (replace(tp,attempt_mode="WRONG"),replace(tp,writer_term=True),replace(tp,qty=2.0),
                    replace(tp,prior_first_fill=3),replace(tp,prior_first_terminal_chain="b"*64)):
                    altered=replace(third,stage_proof_digest=kr_proof_digest(bad.payload()))
                    self.assertNotEqual("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",pure(bad,altered).status)
                for candidate in (pure(tp.payload()),pure(tp,actual=lambda *_:False),pure(tp,legs=(first,second,third,third)),
                    pure(tp,current=replace(custody,holding=1,orderable=1)),
                    audit_continuation(root=root,legs=(first,second,third),action=act,custody=custody,
                        verify_root=lambda *_:True,verify_attempt=lambda *_:True,verify_current=lambda *_:True)):
                    self.assertNotEqual("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",candidate.status)
                legacy=read_stage_ledger(c,self.g,scope=self.scope,symbol=self.symbol,cycle=e.identity.lifecycle_id,
                    native_lifecycle=self.fixture_native_lifecycle,portfolio_epoch="portfolio-A",contract_sha=self.base["sha256"],
                    outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events,include_runner=True)
                self.assertNotEqual("KR_NATIVE_STAGE_LEDGER_VERIFIED",legacy.status)
                self.assertEqual([("BUY",10,Decimal(250)),("SELL",1,Decimal(26)),("SELL",2,Decimal(52)),("SELL",2,Decimal(52)),("SELL",5,Decimal(120))],
                    sorted(c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all()))
            self.now+=timedelta(seconds=6)
            self.assertEqual("APPLIED",m.receipts.drain_sell(rr))
            self.assertEqual("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",m.read_terminal().status)
            self.assertEqual("FIXTURE_SELECTED_ORDINAL3_ONLY",self.g.reserve_sell(**(direct|dict(attempt_id="fourth",client_order_key="fourth"))).status)
            for candidate in (e.identity,alias):
                self.assertFalse(self.g.claims.acquire(candidate,attempt_id="fourth",requested_qty=1,
                    client_order_key="fourth",fresh_validation=True,allow_partial_retry=False).acquired)
        self.assertEqual(["a","stop",ATTEMPT,SPEC.attempt,THIRD_SPEC.attempt],self.transport.requests)
        self.assertEqual((3,5,1),(self.count(self.g.actions),self.count(self.g.attempts),reader.call_count))
        print("KR_TP1_THIRD_FINAL2_NATIVE_FIXTURE",json.dumps(dict(first_fill=2,second_fill=1,third_fill=2,frozen_target=5,
            remaining=0,fresh_holding=0,actual_candidate_fake_posts=3,third_native_default0_rollback=True,
            verified_base3=True,atomic_finalizer_rollback=True,duplicate_pending_denied=True,old_chain_required=True,
            late_old_debt_native_receipt_retained=True,old_claim_conflict_ack_held=True,canonical_alias_denied=True,
            fourth_attempts=0,stage_authorized=False,real_order_authorized=False),sort_keys=True))

    def test_actual_third_last_native_account_sql_quote_ttl_fence(self):
        claim,hp,snapshot,cutoff,reader=self.fixture_third();m=self.third
        with m.installed():
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",m.reserve(claim,hp,snapshot).status)
            permit=m.preio.arm_selected(THIRD_SPEC.attempt,snapshot);self.assertIsNotNone(permit)
            seen=[]
            def late(conn,cursor,statement,parameters,context,executemany):
                if statement.lstrip().upper().startswith("SELECT") and "cc_v4_iso_balance_poll" in statement.lower():
                    seen.append(1)
                    if len(seen)==3:self.now+=timedelta(seconds=6)
            sa.event.listen(self.engine,"before_cursor_execute",late)
            try:denied=m.preio.dispatch_selected(permit,self.transport)
            finally:sa.event.remove(self.engine,"before_cursor_execute",late)
            self.assertEqual((3,"FIXTURE_FINAL_NATIVE_QUOTE_FENCED"),(len(seen),denied))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",m.preio.dispatch_selected(permit,self.transport))
            self.third_state(a_state="UNCERTAIN",total=None,remaining=None,active=THIRD_SPEC.attempt,t_state="UNRESOLVED",fill=None,auth=False)
            with self.engine.connect() as c:
                self.assertEqual("POSSIBLE_SEND",one(c,self.g.dispatch_journal,attempt_id=THIRD_SPEC.attempt)["status"])
            self.assertEqual(0,self.count(self.g.local_no_send))
        self.assertEqual(["a","stop",ATTEMPT,SPEC.attempt],self.transport.requests)

    def test_actual_third_original_hard_priority_preserved(self):
        claim,hp,snapshot,cutoff,reader=self.fixture_third(mark=22);m=self.third;e=self.executor
        with m.installed():
            result=m.reserve(claim,hp,snapshot)
            self.assertTrue(result.status.startswith("FIXTURE_RETRY_NATIVE_PRIORITY_OR_THRESHOLD:"))
            self.assertEqual((0,4),(self.count(m.bindings),self.count(self.g.attempts)))
            native=e.native_args(claim,hp,self.position(2),"native-hard-after-two-cancels",False)
            hard=self.rt.reserve_pb1_protection(claim,attempt_id="native-hard-after-two-cancels",client_order_key="key-native-hard-after-two-cancels",
                writer_term=1,custody_snapshot_id=snapshot,verified_fresh_custody=True,**native)
            self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",2),(hard.status,hard.qty))
            self.assertNotEqual(e.identity,hard.identity)
            with self.engine.connect() as c:p=one(c,self.rt._sell.outcomes,attempt_id="native-hard-after-two-cancels")["native_kr_proof"]
            self.assertEqual("KR_PB1_NATIVE_PROTECTION_V2",p["kind"]);self.assertIn("HARD",p["reason"])
        self.assertEqual(["a","stop",ATTEMPT,SPEC.attempt],self.transport.requests)
        self.assertEqual(0,self.count(m.bindings))
