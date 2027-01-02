"""Actual same-day KR selected ordinal2 native full-only fake validation."""
from dataclasses import replace
from datetime import datetime,timedelta
from decimal import Decimal
from unittest.mock import patch,Mock
from zoneinfo import ZoneInfo
import json
import sqlalchemy as sa
from test_kr_tp1_retry_baseline_fixture import KRRetryBaseline
from kr_tp1_selected_cancel_fixture import ATTEMPT,CLIENT,PARENT,CHILD,FillCapture,one
from kr_tp1_selected_retry_fixture import KRSelectedRetryFixture,SPEC,KIND,RetryDiagnostic
from kr_tp1_selective_fake_execution_fixture import TypedFixtureSettlement
from tp1_common_orderless_continuation import dump,digest,hash_text
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
from trader.compact_core_v4.kr_tp_stage_ledger import read_stage_ledger
from trader.compact_core_v4.cancel_recovery import IsolatedCancelRecovery
from trader.compact_core_v4.settlement_inbox import _decode_sell_receipt
from trader.settlement.core import SettlementConflict,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence

class KRActualOrdinal2(KRRetryBaseline):
    retry_type=KRSelectedRetryFixture

    def tearDown(self):
        if hasattr(self,"retry"):self.retry.meta.drop_all(self.engine)
        super().tearDown()

    def fixture(self,mark=26):
        cap,cancel,balance=self.setup_cancelled_first();e=self.executor
        claim,hp,snapshot=self.current_price(mark,mark+1,12358,3)
        self.retry=self.retry_type(e,cap,cancel,balance)
        # New raw fake transport response, independently composed from the
        # known original native partial book and terminal cancellation facts.
        # The manager does not copy/relabel the historical source body.
        parent=cap.book.rows[-1]|{"rmn_qty":"0","cncl_cfrm_qty":"3","cnc_cfrm_qty":"3","cncl_yn":"Y"}
        child=parent|{"odno":CHILD,"orgn_odno":PARENT,"ord_qty":"3","tot_ccld_qty":"0","tot_ccld_amt":"0","avg_prvs":"0",
            "ord_tmd":(cancel.observed_at-timedelta(seconds=1)).astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S")}
        raw=dict(scope=dict(market="KR",account=e.identity.account_id,epoch=self.scope.epoch,trade_date=self.scope.trading_date.isoformat()),
            query_id="fixture-native-retry-current-complete",complete=True,all_symbols=True,all_sides=True,all_statuses=True,
            all_exchanges=True,fixture_only=True,pages=[dict(page=1,continuation="END",rows=list(cap.book.rows[:2])+[parent,child])])
        self.cutoff_reader=Mock(return_value=dump(raw).encode("utf-8"))
        cutoff=self.retry.capture_cutoff(claim,read_book=self.cutoff_reader)
        self.cutoff_reader.assert_called_once_with(scope=self.scope,symbol=self.symbol,all_exchanges=True)
        return cap,cancel,claim,hp,snapshot,cutoff

    def second_sources(self,m,qty,mark):
        with self.engine.connect() as c:j=one(c,self.g.dispatch_journal,attempt_id=SPEC.attempt)
        submitted=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"])
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            submitted+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":SPEC.odno}})
        row=dict(pdno=self.symbol,ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="01",ord_dvsn_cd="01",
            ord_qty=str(qty),tot_ccld_qty=str(qty),tot_ccld_amt=str(qty*mark),avg_prvs=str(mark),
            odno=SPEC.odno,ord_tmd=submitted.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),
            market="J",rmn_qty="0",cncl_cfrm_qty="0",rjct_qty="0")
        rows=tuple(m.cutoff.rows)+(row,)
        book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",True,True,
            "fixture-native-ordinal2-terminal-full-distinct",1,rows,raw_rows_digest(rows))
        return ack,book

    def retry_state(self,*,state,total,remaining,active,attempt_state,filled,authoritative):
        with self.engine.connect() as c:
            a=one(c,self.g.actions,action_key=self.retry.identity.action_key);t=one(c,self.g.attempts,attempt_id=SPEC.attempt)
            r=one(c,self.g.reservations,attempt_id=SPEC.attempt);old=one(c,self.g.attempts,attempt_id=ATTEMPT)
        self.assertEqual((5,2,state,total,remaining,active,self.scope.trading_date),
            (a["target_qty"],a["filled_qty_before_attempt"],a["action_state"],a["cumulative_filled_qty"],
             a["remaining_target_qty"],a["active_attempt_id"],a["trade_date"]))
        self.assertEqual((2,3,SPEC.client,attempt_state,filled,authoritative),
            (t["attempt_no"],t["requested_qty"],t["client_order_key"],t["attempt_state"],t["cumulative_filled_qty"],t["authoritative"]))
        self.assertEqual(("CANCELLED_PARTIAL_FILL",2,True),(old["attempt_state"],old["cumulative_filled_qty"],old["authoritative"]))
        self.assertEqual((3,0 if filled is None else filled,attempt_state=="FILLED"),(r["requested"],r["filled"],r["terminal"]))

    def test_actual_ordinal2_same_root_full_native_receipt_and_rollback(self):
        cap,cancel,claim,hp,snapshot,cutoff=self.fixture();m=self.retry;e=self.executor
        with m.installed():
            self.assertEqual("FIXTURE_SELECTED_ORDINAL2_ONLY",self.g.reserve_sell(scope=self.scope,identity=e.identity,symbol=self.symbol,
                attempt_id=SPEC.attempt,client_order_key=SPEC.client,qty=3,writer_term=1,custody_snapshot_id=snapshot,
                verified_fresh_custody=True).status)
            rogue=self.g.claims.acquire(e.identity,attempt_id=SPEC.attempt,requested_qty=3,client_order_key=SPEC.client,
                fresh_validation=True,allow_partial_retry=True)
            self.assertEqual((False,"FIXTURE_SELECTED_ORDINAL2_CLAIM_ONLY"),(rogue.acquired,rogue.reason))
            self.assertEqual("FIXTURE_SELECTED_ORDINAL2_ONLY",self.rt._sell.reserve_then_complete(claim,identity=e.identity,
                attempt_id=SPEC.attempt,client_order_key=SPEC.client,qty=3,writer_term=1,custody_snapshot_id=snapshot,
                verified_fresh_custody=True).status)
            self.assertEqual("FIXTURE_RETRY_NATIVE_PRIORITY_OR_THRESHOLD:KR_OTHER_NATIVE_PROTECTION_ROUTE_REQUIRED",
                m.reserve(claim,hp,snapshot,other=True).status)
            raw=json.loads(cutoff.raw_pages_json);raw["pages"][0]["rows"].pop();coherent=dump(raw)
            for bad in (replace(cutoff,raw_pages_digest="e"*64),replace(cutoff,raw_pages_json=coherent,raw_pages_digest=hash_text(coherent)),
                    replace(cutoff,observed_at=cancel.observed_at)):
                m.cutoff=bad
                self.assertEqual("FIXTURE_SELECTED_RETRY_UNPROVEN",m.reserve(claim,hp,snapshot).status)
            m.cutoff=cutoff
            native=m.balance;m.balance=replace(native,rows_sha256="f"*64)
            self.assertEqual("FIXTURE_SELECTED_RETRY_UNPROVEN",m.reserve(claim,hp,snapshot).status)
            m.balance=native
            # Orphan typed target cannot hide behind the valid keyed root.
            targets=e.registry.targets
            with self.engine.begin() as c:
                row=c.execute(sa.select(targets)).mappings().one()
                c.execute(targets.insert().values(**(dict(row)|{"cycle":"fixture-orphan-target"})))
            self.assertEqual("FIXTURE_SELECTED_RETRY_UNPROVEN",m.reserve(claim,hp,snapshot).status)
            with self.engine.begin() as c:c.execute(targets.delete().where(targets.c.cycle=="fixture-orphan-target"))
            def fail_binding():raise RuntimeError("fixture ordinal2 binding failure")
            with self.assertRaisesRegex(RuntimeError,"fixture ordinal2 binding failure"):
                m.reserve(claim,hp,snapshot,fault=fail_binding)
            self.assertEqual("CLAIMED",self.event_row(claim)["state"])
            self.assertEqual(0,self.count(m.bindings));self.assertEqual(3,self.count(self.g.attempts))
            out=m.reserve(claim,hp,snapshot)
            self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",SPEC.attempt),(out.status,out.attempt_id))
            self.retry_state(state="IN_FLIGHT",total=None,remaining=None,active=SPEC.attempt,attempt_state="CREATED",filled=None,authoritative=False)
            with self.engine.connect() as c:
                original=one(c,self.rt._sell.outcomes,attempt_id=SPEC.attempt);p=original["native_kr_proof"]
                side=one(c,m.bindings,attempt_id=SPEC.attempt);a=one(c,self.g.actions,action_key=e.identity.action_key)
                old=one(c,self.g.attempts,attempt_id=ATTEMPT)
                actual_reservation=one(c,self.g.reservations,attempt_id=SPEC.attempt)
            self.assertEqual((3,e.identity.action_key,self.symbol,SPEC.client),
                (actual_reservation["requested"],actual_reservation["action_key"],actual_reservation["symbol"],actual_reservation["client_key"]))
            self.assertEqual((KIND,2,5,3,2,1,self.base["sha256"],cutoff.sha256),
                (p["kind"],p["ordinal"],p["root_target_qty"],p["qty"],p["prior_fill"],p["legacy_proposal"]["qty"],
                 p["contract_sha"],p["cutoff_sha"]))
            enroll=self.probe.table
            with self.engine.begin() as c:
                row=c.execute(sa.select(enroll)).mappings().one()
                c.execute(enroll.insert().values(**(dict(row)|{"cycle":"fixture-orphan-enroll","attempt_id":"fixture-orphan-enroll"})))
            self.assertIsNone(m.preio.arm_selected(SPEC.attempt,snapshot))
            with self.engine.begin() as c:c.execute(enroll.delete().where(enroll.c.cycle=="fixture-orphan-enroll"))
            self.assertIsNone(self.rt.arm_sell(identity=e.identity,symbol=self.symbol,attempt_id=SPEC.attempt,writer_term=1,
                custody_snapshot_id=snapshot,verified_fresh_quote=True))
            # Actual original late superseded observation changes the action
            # and old terminal cumulative; selected preIO must deny. This is
            # an adversarial isolated claim-only mutation, no broker/econ,
            # restored exactly before the positive fake route.
            with self.engine.begin() as c:
                self.g.claims.record_observation(e.identity,attempt_id=ATTEMPT,state="PARTIALLY_FILLED",
                    cumulative_filled_qty=3,authoritative=True,_conn=c)
                self.assertEqual("UNCERTAIN",one(c,self.g.actions,action_key=e.identity.action_key)["action_state"])
            self.assertIsNone(m.preio.arm_selected(SPEC.attempt,snapshot))
            with self.engine.begin() as c:
                c.execute(self.g.actions.update().where(self.g.actions.c.action_key==e.identity.action_key).values(**dict(a)))
                c.execute(self.g.attempts.update().where(self.g.attempts.c.attempt_id==ATTEMPT).values(**dict(old)))
            # Coherent forged proof+sidecar rehash cannot recreate first
            # target or validated current source/terminal chain.
            forged=p|{"prior_terminal_chain":"a"*64}
            body=m.binding_body(forged)
            with self.engine.begin() as c:
                c.execute(self.rt._sell.outcomes.update().where(self.rt._sell.outcomes.c.attempt_id==SPEC.attempt)
                    .values(native_kr_proof=forged,native_kr_proof_digest=kr_proof_digest(forged)))
                c.execute(m.bindings.update().values(body=dump(body),digest=digest(body)))
            self.assertIsNone(m.preio.arm_selected(SPEC.attempt,snapshot))
            with self.engine.begin() as c:
                c.execute(self.rt._sell.outcomes.update().where(self.rt._sell.outcomes.c.attempt_id==SPEC.attempt)
                    .values(native_kr_proof=p,native_kr_proof_digest=original["native_kr_proof_digest"]))
                c.execute(m.bindings.update().values(body=side["body"],digest=side["digest"]))
                prior=one(c,m.prior.cancel_source,attempt_id=ATTEMPT)
                bad=json.loads(prior["body"]);bad["source"]["query_id"]="coherent-wrong-raw-source"
                c.execute(m.prior.cancel_source.update().values(body=dump(bad),digest=digest(bad)))
            self.assertIsNone(m.preio.arm_selected(SPEC.attempt,snapshot))
            with self.engine.begin() as c:
                c.execute(m.prior.cancel_source.update().values(body=prior["body"],digest=prior["digest"]))
                c.execute(self.g.dispatch_journal.insert().values(attempt_id="orphan-retry-journal",token_digest="e"*64,
                    action_key="e"*64,writer_term=1,snapshot_id="unmatched",status="POSSIBLE_SEND",kr_native_intent=None))
            self.assertIsNone(m.preio.arm_selected(SPEC.attempt,snapshot))
            with self.engine.begin() as c:c.execute(self.g.dispatch_journal.delete().where(self.g.dispatch_journal.c.attempt_id=="orphan-retry-journal"))
            self.assertEqual("FIXTURE_ORDINAL2_CANCEL_UNSUPPORTED",IsolatedCancelRecovery(self.g).apply(
                identity=e.identity,symbol=self.symbol,attempt_id=SPEC.attempt,proof=None))
            self.assertEqual("FIXTURE_ORDINAL2_CANCEL_UNSUPPORTED",IsolatedCancelRecovery(self.g)._apply(
                identity=e.identity,symbol=self.symbol,attempt_id=SPEC.attempt,proof=None,budget=None))
            permit=m.preio.arm_selected(SPEC.attempt,snapshot);self.assertIsNotNone(permit)
            self.retry_state(state="UNCERTAIN",total=None,remaining=None,active=SPEC.attempt,attempt_state="UNRESOLVED",filled=None,authoritative=False)
            self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,self.transport,verified_fresh_quote=True))
            self.assertEqual("FAKE_ACK_OBSERVED",m.preio.dispatch_selected(permit,self.transport))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",m.preio.dispatch_selected(permit,self.transport))
            ack,book=self.second_sources(m,actual_reservation["requested"],26);m.acks[SPEC.stage]=ack;m.books[SPEC.stage]=book
            bound=dict(identity=e.identity,symbol=self.symbol,attempt_id=SPEC.attempt,client_key=SPEC.client)
            self.assertEqual("ACK_BOUND_NO_DISPATCH",m.receipts.bind_sell_ack(**bound,receipt=ack))
            self.retry_state(state="IN_FLIGHT",total=2,remaining=3,active=SPEC.attempt,attempt_state="ACKED",filled=0,authoritative=True)
            self.assertEqual("FIXTURE_RETRY_TERMINAL_UNPROVEN",m.read_terminal().status)
            # Full-only fixture explicitly refuses a second partial raw
            # receipt. This is a residual product blocker, not a live policy.
            rows=book.rows[:-1]+(book.rows[-1]|{"tot_ccld_qty":"1","tot_ccld_amt":"26","rmn_qty":"2"},)
            partial=replace(book,rows=rows,rows_sha256=raw_rows_digest(rows))
            with self.assertRaises(SettlementConflict):m.receipts.receive_sell(**bound,broker_order_no=SPEC.odno,book=partial)
            with self.assertRaises(SettlementConflict):self.rt.receipts.receive_sell(**bound,broker_order_no=SPEC.odno,book=book)
            self.now+=timedelta(seconds=2)
            rr=m.receipts.receive_sell(**bound,broker_order_no=SPEC.odno,book=book)
            with self.engine.connect() as c:
                rec=one(c,self.g.receipts,digest=rr);_,_,obs,_,_=_decode_sell_receipt(rec,rr)
            key=canonical_settlement_key(obs);eid=_evidence_id(obs);custody_before=dict(self.custody())
            # Actual ORIGINAL native KR base0 receipt rollback baseline:
            # same PENDING raw native receipt, exact prior terminal2, actual
            # original record_observation returns aggregate5. Default native
            # base0 rejects before reservation/custody/economic commit.
            selected_settlement=m.receipts.sell;m.receipts.sell=TypedFixtureSettlement(m)
            record=self.g.claims.record_observation;base_seen=[]
            def observe_record(identity,**kw):
                result=record(identity,**kw)
                if kw.get("attempt_id")==SPEC.attempt:
                    base_seen.append((result.cumulative_filled_qty,result.action_state,result.active_attempt_id))
                return result
            try:
                with patch.object(self.g.claims,"record_observation",side_effect=observe_record):
                    with self.assertRaisesRegex(SettlementConflict,"ISOLATED_NATIVE_CLAIM_DELTA_CONFLICT"):
                        m.receipts.drain_sell(rr)
            finally:m.receipts.sell=selected_settlement
            self.assertEqual([(5,"SATISFIED",None)],base_seen)
            self.retry_state(state="IN_FLIGHT",total=2,remaining=3,active=SPEC.attempt,attempt_state="ACKED",filled=0,authoritative=True)
            self.assertEqual(custody_before,dict(self.custody()))
            with self.engine.connect() as c:
                self.assertEqual("PENDING",one(c,self.g.receipts,digest=rr)["state"])
                self.assertIsNone(one(c,applications,settlement_key=key));self.assertIsNone(one(c,evidence,evidence_id=eid))
                self.assertEqual([("BUY",10,Decimal(250)),("SELL",2,Decimal(52)),("SELL",5,Decimal(120))],
                    sorted(c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all()))
            # Coherent existing base0 application cannot qualify as a new
            # native insert, including a race after outer projection.
            fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
                "client_order_key","broker_trade_date","exchange","side","currency")
            scope={f:getattr(obs,f) for f in fields}
            app_values=dict(**scope,settlement_key=key,requested_qty=obs.requested_qty,
                applied_qty=0,applied_notional=Decimal(0),priced_qty=0,price_status="PRICE_PENDING",settlement_status="QUANTITY_PENDING")
            with self.engine.begin() as c:c.execute(applications.insert().values(**app_values))
            with self.assertRaises(SettlementConflict):m.receipts.drain_sell(rr)
            with self.engine.begin() as c:c.execute(applications.delete().where(applications.c.settlement_key==key))
            import trader.compact_core_v4.settlement_inbox as native_settle
            original=native_settle.settle_atomic;race_seen=[]
            def race(engine,observation,apply,**kw):
                race_seen.append(True)
                with engine.begin() as c:c.execute(applications.insert().values(**app_values))
                return original(engine,observation,apply,**kw)
            with patch.object(native_settle,"settle_atomic",side_effect=race):
                with self.assertRaisesRegex(SettlementConflict,"FIXTURE_DOWNSTREAM_ATOMIC_INSERT_WITNESS_UNPROVEN"):
                    m.receipts.drain_sell(rr)
            self.assertEqual([True],race_seen)
            with self.engine.begin() as c:
                self.assertEqual(0,one(c,applications,settlement_key=key)["applied_qty"])
                self.assertIsNone(one(c,evidence,evidence_id=eid))
                c.execute(applications.delete().where(applications.c.settlement_key==key))
            self.assertEqual(custody_before,dict(self.custody()))
            # Actual original atomic kernel inserts new application/evidence
            # and applies ordinal2 economics, then fault after native finalize
            # rolls all of it back. Prior economic aggregate remains 2.
            import trader.compact_core_v4.settlement_inbox as native_settle
            old_atomic=native_settle.settle_atomic;seen=[]
            def fail_atomic(engine,observation,apply,**kw):
                final=kw["finalize_receipt"]
                def fault(c,actual,replayed):
                    self.assertFalse(replayed)
                    app=one(c,applications,settlement_key=key);action=one(c,self.g.actions,action_key=e.identity.action_key)
                    self.assertEqual((3,Decimal(78),5,0),(app["applied_qty"],app["applied_notional"],
                        action["cumulative_filled_qty"],action["remaining_target_qty"]))
                    result=final(c,actual,replayed);seen.append(True)
                    raise RuntimeError("fixture ordinal2 original receipt rollback")
                return old_atomic(engine,observation,apply,**(kw|{"finalize_receipt":fault}))
            with patch.object(native_settle,"settle_atomic",side_effect=fail_atomic):
                with self.assertRaisesRegex(RuntimeError,"fixture ordinal2 original receipt rollback"):
                    m.receipts.drain_sell(rr)
            self.assertEqual([True],seen)
            self.retry_state(state="IN_FLIGHT",total=2,remaining=3,active=SPEC.attempt,attempt_state="ACKED",filled=0,authoritative=True)
            self.assertEqual(custody_before,dict(self.custody()))
            with self.engine.connect() as c:
                self.assertEqual("PENDING",one(c,self.g.receipts,digest=rr)["state"])
                self.assertIsNone(one(c,applications,settlement_key=key));self.assertIsNone(one(c,evidence,evidence_id=eid))
                self.assertEqual([("BUY",10,Decimal(250)),("SELL",2,Decimal(52)),("SELL",5,Decimal(120))],
                    sorted(c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all()))
            self.assertEqual("APPLIED",m.receipts.drain_sell(rr));self.assertEqual("APPLIED",m.receipts.drain_sell(rr))
            # Adversarial former split shape: exact economic application and
            # evidence exist, but receipt manually PENDING. Run actual native
            # duplicate replay path under same transaction, deny promotion.
            with self.engine.begin() as c:
                exact_applied=one(c,self.g.receipts,digest=rr)
                exact_app=one(c,applications,settlement_key=key)
                c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==rr).values(state="PENDING"))
            with self.assertRaisesRegex(SettlementConflict,"FIXTURE_SELECTED_RETRY_PENDING_REPLAY_UNPROVEN"):
                m.receipts.drain_sell(rr)
            with self.engine.begin() as c:
                self.assertEqual(dict(exact_applied)|{"state":"PENDING"},dict(one(c,self.g.receipts,digest=rr)))
                self.assertEqual(dict(exact_app),dict(one(c,applications,settlement_key=key)))
                c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==rr).values(state="APPLIED"))
            self.retry_state(state="SATISFIED",total=5,remaining=0,active=None,attempt_state="FILLED",filled=3,authoritative=True)
            h=self.custody();self.assertEqual((0,True),(h["holding"],h["uncertain"]))
            m.closed[SPEC.stage]=FillCapture(rr,book,ack,self.now,h["snapshot_id"],h["revision"])
            self.assertEqual("FIXTURE_RETRY_TERMINAL_UNPROVEN",m.read_terminal().status)
            m.balance=self.fresh(0)
            self.assertEqual(RetryDiagnostic("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",5,0,"FULL_CLOSED_NO_DOWNSTREAM"),m.read_terminal())
            # Current quote expires, but immutable native old+new historical
            # receipt verification remains possible without granting order.
            self.now+=timedelta(seconds=6)
            self.assertEqual("APPLIED",m.receipts.drain_sell(rr))
            self.assertEqual("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",m.read_terminal().status)
            self.assertEqual("FIXTURE_SELECTED_ORDINAL2_ONLY",self.g.reserve_sell(scope=self.scope,identity=e.identity,symbol=self.symbol,
                attempt_id="third",client_order_key="third",qty=1,writer_term=1,custody_snapshot_id=self.custody()["snapshot_id"],
                verified_fresh_custody=True).status)
            with self.engine.connect() as c:
                legacy=read_stage_ledger(c,self.g,scope=self.scope,symbol=self.symbol,cycle=e.identity.lifecycle_id,
                    native_lifecycle=self.fixture_native_lifecycle,portfolio_epoch="portfolio-A",contract_sha=self.base["sha256"],
                    outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events,include_runner=True)
                self.assertNotEqual("KR_NATIVE_STAGE_LEDGER_VERIFIED",legacy.status)
                self.assertEqual([("BUY",10,Decimal(250)),("SELL",2,Decimal(52)),("SELL",3,Decimal(78)),("SELL",5,Decimal(120))],
                    sorted(c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all()))
        self.assertEqual(["a","stop",ATTEMPT,SPEC.attempt],self.transport.requests)
        self.assertEqual(1,self.cutoff_reader.call_count)
        self.assertEqual((3,4,2),(self.count(self.g.actions),self.count(self.g.attempts),self.count(e.bindings)+self.count(m.bindings)))
        print("KR_TP1_ORDINAL2_NATIVE_FULL_FIXTURE",json.dumps(dict(first_target=5,first_fill=2,terminal_cancel3=3,ordinal2_full=3,
            aggregate_filled=5,remaining_holding=0,actual_fake_candidate_posts=2,actual_real_orders=0,
            actual_original_native_base0_rollback=True,actual_second_receipt_rollback=True,base0_insert_race_fenced=True,pending_replay_denied=True,prior_economics_preserved=True,old_late_novel_fenced=True,
            no_generic_retry=True,no_phantom_stage=True,second_partial_held=True,stage_authorized=False),sort_keys=True))

    def test_actual_retry_final_native_quote_fence_preserves_possible_send(self):
        cap,cancel,claim,hp,snapshot,cutoff=self.fixture();m=self.retry
        with m.installed():
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",m.reserve(claim,hp,snapshot).status)
            permit=m.preio.arm_selected(SPEC.attempt,snapshot);self.assertIsNotNone(permit)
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
            self.retry_state(state="UNCERTAIN",total=None,remaining=None,active=SPEC.attempt,
                attempt_state="UNRESOLVED",filled=None,authoritative=False)
            with self.engine.connect() as c:
                self.assertEqual("POSSIBLE_SEND",one(c,self.g.dispatch_journal,attempt_id=SPEC.attempt)["status"])
            self.assertEqual(0,self.count(self.g.local_no_send))
            self.assertEqual("FIXTURE_SELECTED_ORDINAL2_ONLY",self.g.reserve_sell(scope=self.scope,identity=m.identity,symbol=self.symbol,
                attempt_id="third-late",client_order_key="third-late",qty=3,writer_term=1,
                custody_snapshot_id=snapshot,verified_fresh_custody=True).status)
        self.assertEqual(["a","stop",ATTEMPT],self.transport.requests)
        print("KR_TP1_ORDINAL2_LATE_FINAL_FIXTURE",json.dumps(dict(final_account_selects=3,late_quote_fenced=True,
            possible_send_retained=True,ordinal2_fake_posts=0,no_retry=True,real_orders=0),sort_keys=True))

    def test_actual_selected_retry_preserves_original_hard_priority(self):
        cap,cancel,claim,hp,snapshot,cutoff=self.fixture(mark=22);m=self.retry;e=self.executor
        with m.installed():
            result=m.reserve(claim,hp,snapshot)
            self.assertTrue(result.status.startswith("FIXTURE_RETRY_NATIVE_PRIORITY_OR_THRESHOLD:"))
            self.assertEqual(0,self.count(m.bindings));self.assertEqual(3,self.count(self.g.attempts))
            native=e.native_args(claim,hp,self.position(3),"native-hard-after-cancel",False)
            hard=self.rt.reserve_pb1_protection(claim,attempt_id="native-hard-after-cancel",client_order_key="key-native-hard-after-cancel",
                writer_term=1,custody_snapshot_id=snapshot,verified_fresh_custody=True,**native)
            self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",3),(hard.status,hard.qty))
            self.assertNotEqual(e.identity,hard.identity)
            with self.engine.connect() as c:p=one(c,self.rt._sell.outcomes,attempt_id="native-hard-after-cancel")["native_kr_proof"]
            self.assertEqual("KR_PB1_NATIVE_PROTECTION_V2",p["kind"])
            self.assertIn("HARD",p["reason"])
        self.assertEqual(["a","stop",ATTEMPT],self.transport.requests)
        self.assertEqual(0,self.count(m.bindings))
        print("KR_TP1_RETRY_HARD_PRIORITY_FIXTURE",json.dumps(dict(native_hard_reserved=3,retry_reserved=0,new_fake_posts=0,real_orders=0),sort_keys=True))
