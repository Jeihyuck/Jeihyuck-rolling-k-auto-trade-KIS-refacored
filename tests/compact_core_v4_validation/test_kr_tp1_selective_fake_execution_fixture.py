"""Actual isolated candidate first fake execution; no real order or retry."""
from datetime import datetime,time,timedelta,timezone
from decimal import Decimal
from dataclasses import replace
from unittest.mock import patch
import json,unittest
from zoneinfo import ZoneInfo
import sqlalchemy as sa
from test_kr_tp1_residual_typed_target_fixture import KRResidualUnion
from test_kr_tp1_actual_prior_stop_fixture import KRActualPriorStopFixture
from kr_tp1_selective_fake_execution_fixture import KRSelectiveFakeFixture,KIND,ROOT
from tp1_common_target_fixture_registry import dump,digest
from trader.compact_core_v4.decision_payload import encode
from trader.compact_core_v4.kr_tp_stage_ledger import read_stage_ledger
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck,KRSubmitIntent
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.close_review import FinalBrokerSnapshot
from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
from trader.compact_core_v4.us_sell_cash_refresh import KRSellCashProof
from trader.kr.paper_stop36_policy import evaluate_kr_pb1_paper_stop36
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementConflict
from trader.settlement.schema import applications

class KRActualSelectiveFake(KRResidualUnion):
    def tearDown(self):
        if hasattr(self,"executor"):self.executor.meta.drop_all(self.engine)
        # Original make_ws helper owns a separate entry inbox object; actual
        # runtime metadata also includes native SELL outcomes. Drop exactly
        # this test scratch runtime schema on shared local PG before next case.
        if hasattr(self,"rt"):self.rt.metadata.drop_all(self.engine)
        super().tearDown()

    def current_price(self,bid,ask,volume,qty):
        if getattr(self,"late_session_fixture",False) and bid==26 and qty==5 and not getattr(self,"target_created",False):
            self.now=datetime.combine(self.scope.trading_date,time(15,29,57),ZoneInfo("Asia/Seoul")).astimezone(timezone.utc)
            self.assertEqual("BALANCE_SOURCE_VERIFIED",self.rt.refresh_pb1_balance_source(read_balance=lambda s:self.balance(s,5)).source_status)
        return super().current_price(bid,ask,volume,qty)

    def setup_selected(self):
        # Prior independently green source and target full residual union.
        KRActualPriorStopFixture.test_actual_native_soft_stop_fill_same_cycle_overrides_breakout(self)
        self.assertTrue(self.target_created)
        if getattr(self,"late_session_fixture",False):
            self.assertEqual(self.first_claim.item.event.observed_at.isoformat(),self.now.isoformat())
            self.assertEqual("15:29:58",self.now.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H:%M:%S"))
        self.executor=KRSelectiveFakeFixture(self)
        self.assertEqual("CLAIMED",self.event_row(self.first_claim)["state"])
        return self.first_claim,self.first_hp,self.position(5),self.custody()["snapshot_id"]

    def event_row(self,claim):
        with self.engine.connect() as c:return c.execute(sa.select(self.rt._inbox.events).where(
            self.rt._inbox.events.c.identity==claim.identity)).mappings().one()
    def custody(self):
        with self.engine.connect() as c:return c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",
            self.g.custody.c.account==self.account,self.g.custody.c.symbol==self.symbol)).mappings().one()
    def cashrow(self):
        with self.engine.connect() as c:return c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR",
            self.buy.cash.c.account==self.account)).mappings().one()
    def baseline(self,claim):
        self.assertEqual(2,self.count(self.g.actions));self.assertEqual(2,self.count(self.g.attempts))
        self.assertEqual(1,self.count(self.g.reservations));self.assertEqual(1,self.count(self.rt._sell.outcomes))
        self.assertEqual(0,self.count(self.executor.bindings));self.assertEqual(["a","stop"],self.transport.requests)
        ev=self.event_row(claim)
        self.assertEqual(("CLAIMED",claim.token,claim.term,encode(claim.item)[1]),(ev["state"],ev["token"],ev["term"],ev["digest"]))

    def native_candidate_ack_and_book(self,partial=False):
        e=self.executor
        with self.engine.connect() as c:j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="candidate-tp1")).mappings().one()
        submitted=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"])
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],submitted+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":"777"}})
        row=dict(pdno=self.symbol,ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="01",ord_dvsn_cd="01",
            ord_qty="5",tot_ccld_qty="2" if partial else "5",tot_ccld_amt="52" if partial else "130",avg_prvs="26",
            odno="0000000777",ord_tmd=submitted.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),
            market="J",rmn_qty="3" if partial else "0",cncl_cfrm_qty="0",rjct_qty="0")
        original_prior=self.saved_capture[2].original_book
        rows=original_prior.rows+(row,)
        book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",True,True,
            "fixture-candidate-partial" if partial else "fixture-candidate-full",1,rows,raw_rows_digest(rows))
        return ack,book

    def corrupt_binding(self):
        table=self.executor.bindings
        with self.engine.begin() as c:
            self.assertIsNotNone(self.g._locked(c,self.g.writer,dict(market="KR",account=self.account),"term"))
            row=c.execute(sa.select(table)).mappings().one()
            bad=json.loads(row["body"]);bad["qty"]=4
            c.execute(table.update().where(table.c.attempt_id=="candidate-tp1").values(body=dump(bad),digest=digest(bad)))
        return row
    def restore_binding(self,row):
        table=self.executor.bindings
        with self.engine.begin() as c:
            self.assertIsNotNone(self.g._locked(c,self.g.writer,dict(market="KR",account=self.account),"term"))
            c.execute(table.update().where(table.c.attempt_id=="candidate-tp1").values(body=row["body"],digest=row["digest"]))

    def preio_orphan_negatives(self,snapshot):
        e=self.executor;g=self.g;original=e.complete_preio_roots
        def journal(c):
            c.execute(g.dispatch_journal.insert().values(attempt_id="orphan-selected-journal",token_digest="f"*64,
                action_key=e.identity.action_key,writer_term=1,snapshot_id=snapshot,status="POSSIBLE_SEND",kr_native_intent=None))
        def receipt(c):
            r=dict(c.execute(sa.select(g.receipts).where(g.receipts.c.attempt_id=="stop")).mappings().first())
            c.execute(g.receipts.insert().values(**(r|{"digest":"1"*64,"attempt_id":"orphan-selected-applied","state":"APPLIED"})))
        def ack(c):
            r=dict(c.execute(sa.select(g.ack_bindings).where(g.ack_bindings.c.attempt_id=="stop")).mappings().one())
            c.execute(g.ack_bindings.insert().values(**(r|{"attempt_id":"orphan-selected-ack","broker_order_no":"9999999998","client_key":"orphan-selected-ack"})))
        def typed(c):
            r=dict(c.execute(sa.select(e.bindings)).mappings().one())
            c.execute(e.bindings.insert().values(**(r|{"attempt_id":"orphan-typed-proof"})))
        def outcome(c):
            o=self.rt._sell.outcomes;r=dict(c.execute(sa.select(o).where(o.c.attempt_id=="candidate-tp1")).mappings().one())
            c.execute(o.insert().values(**(r|{"identity":"e"*64,"attempt_id":"orphan-selected-outcome","client_key":"orphan-selected-outcome"})))
        cases=(("journal",journal),("applied_receipt",receipt),("ack",ack),("typed_proof",typed),("outcome",outcome))
        for name,mutate in cases:
            seen=[]
            def injected(c,p,r,j):
                sp=c.begin_nested()
                try:
                    try:mutate(c)
                    except Exception as exc:raise AssertionError("fixture preIO orphan setup failed: "+name) from exc
                    seen.append(name);return original(c,p,r,j)
                finally:sp.rollback()
            with patch.object(e,"complete_preio_roots",side_effect=injected):
                self.assertIsNone(e.preio.arm_selected("candidate-tp1",snapshot))
            self.assertEqual([name],seen)
            with self.engine.connect() as c:tt=c.execute(sa.select(g.attempts).where(g.attempts.c.attempt_id=="candidate-tp1")).mappings().one()
            self.assertEqual("CREATED",tt["attempt_state"])
            self.assertEqual(2,self.count(g.dispatch_journal));self.assertEqual(4,self.count(g.receipts))
            self.assertEqual(2,self.count(g.ack_bindings));self.assertEqual(1,self.count(e.bindings))
            self.assertEqual(2,self.count(self.rt._sell.outcomes))
        self.preio_negative_count=len(cases)

    def test_actual_dedicated_first_candidate_fake_full_lifecycle(self):
        claim,hp,pos,snapshot=self.setup_selected();e=self.executor
        with e.installed():
            self.assertIn("KR_OTHER_NATIVE_PROTECTION_ROUTE_REQUIRED",e.reserve(claim,hp,pos,snapshot,other=True).status)
            self.baseline(claim)
            legacy,guard=e.legacy_proposal(claim,hp,pos,"candidate-native-tp1")
            self.assertEqual((ROOT,1),(legacy.proof.identity.action,legacy.proof.qty))
            raw_args=dict(scope=self.scope,identity=e.identity,symbol=self.symbol,attempt_id="raw",client_order_key="raw-key",
                qty=1,writer_term=1,custody_snapshot_id=snapshot,verified_fresh_custody=True)
            for action in (ROOT,"SELL:TP1","SELL:UNRECOGNIZED"):
                ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"PB1",e.identity.lifecycle_id,action,self.scope.trading_date)
                self.assertEqual("FIXTURE_SELECTED_TYPED_TP1_ONLY",self.g.reserve_sell(**(raw_args|{"identity":ident})).status)
            self.assertEqual("FIXTURE_SELECTED_TYPED_TP1_ONLY",self.rt._sell.reserve_then_complete(claim,identity=e.identity,
                attempt_id="raw",client_order_key="raw-key",qty=1,writer_term=1,custody_snapshot_id=snapshot,
                verified_fresh_custody=True,_kr_native_proof=legacy.proof,_kr_stage_guard=guard).status)
            ordinary=self.rt.reserve_pb1_protection(claim,attempt_id="v2",client_order_key="v2-key",writer_term=1,
                custody_snapshot_id=snapshot,verified_fresh_custody=True,**e.native_args(claim,hp,pos,"candidate-native-tp1",False))
            self.assertEqual("FIXTURE_SELECTED_TYPED_TP1_ONLY",ordinary.status);self.baseline(claim)
            # Tampered immutable first target must not reach the native economic path.
            with self.engine.begin() as c:
                original=c.execute(sa.select(self.registry.targets)).mappings().one()
                c.execute(self.registry.targets.update().values(digest="0"*64))
            self.assertEqual("FIXTURE_SELECTED_TARGET_GUARD_DENIED",e.reserve(claim,hp,pos,snapshot).status)
            self.baseline(claim)
            with self.engine.begin() as c:c.execute(self.registry.targets.update().values(digest=original["digest"]))
            def fail():raise RuntimeError("fixture target binding post-reserve fault")
            with self.assertRaisesRegex(RuntimeError,"fixture target binding post-reserve fault"):
                e.reserve(claim,hp,pos,snapshot,after=fail)
            self.baseline(claim)
            out=e.reserve(claim,hp,pos,snapshot)
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
            self.assertEqual(3,self.count(self.g.actions));self.assertEqual(3,self.count(self.g.attempts))
            self.assertEqual(2,self.count(self.g.reservations));self.assertEqual(1,self.count(e.bindings))
            self.assertEqual("DONE",self.event_row(claim)["state"])
            self.assertNotEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",e.reserve(claim,hp,pos,snapshot).status)
            with self.engine.connect() as c:
                o=c.execute(sa.select(self.rt._sell.outcomes).where(self.rt._sell.outcomes.c.attempt_id=="candidate-tp1")).mappings().one()
            p=o["native_kr_proof"];self.assertEqual((KIND,5,1),(p["kind"],p["qty"],p["legacy_proposal"]["qty"]))
            self.assertEqual(self.first_target.digest,p["target_digest"])
            self.assertIsNone(self.rt.arm_sell(identity=e.identity,symbol=self.symbol,attempt_id="candidate-tp1",writer_term=1,
                custody_snapshot_id=snapshot,verified_fresh_quote=True))
            # Attempt raw V2 masquerade with actual candidate qty and rehash.
            # Generic native outer arm would otherwise accept the old kind;
            # selected cycle must still deny it, typed arm must reject.
            from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
            forged=p["legacy_proposal"]|{"qty":5}
            tab=self.rt._sell.outcomes
            with self.engine.begin() as c:
                c.execute(tab.update().where(tab.c.attempt_id=="candidate-tp1").values(native_kr_proof=forged,native_kr_proof_digest=kr_proof_digest(forged)))
            self.assertIsNone(self.rt.arm_sell(identity=e.identity,symbol=self.symbol,attempt_id="candidate-tp1",writer_term=1,
                custody_snapshot_id=snapshot,verified_fresh_quote=True))
            self.assertIsNone(e.preio.arm_selected("candidate-tp1",snapshot))
            with self.engine.begin() as c:
                c.execute(tab.update().where(tab.c.attempt_id=="candidate-tp1").values(native_kr_proof=p,native_kr_proof_digest=o["native_kr_proof_digest"]))
            # Raw inherited arm cannot persist a crafted wrong portfolio or deadline.
            self.assertIsNone(e.preio.arm(scope=self.scope,identity=e.identity,symbol=self.symbol,attempt_id="candidate-tp1",
                writer_term=1,custody_snapshot_id=snapshot,verified_fresh_quote=True,
                kr_intent=KRSubmitIntent("wrong-portfolio","LIMIT",self.now),kr_quote_deadline=self.now+timedelta(seconds=30),kr_expected_custody=(5,5)))
            with self.engine.connect() as c:raw_t=c.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id=="candidate-tp1")).mappings().one()
            self.assertEqual("CREATED",raw_t["attempt_state"]);self.assertEqual(2,self.count(self.g.dispatch_journal))
            row=self.corrupt_binding()
            self.assertIsNone(e.preio.arm_selected("candidate-tp1",snapshot))
            self.assertEqual(2,self.count(self.g.dispatch_journal))  # native BUY and original stop only
            self.restore_binding(row)
            self.preio_orphan_negatives(snapshot)
            permit=e.preio.arm_selected("candidate-tp1",snapshot);self.assertIsNotNone(permit)
            with self.engine.begin() as c:
                self.assertIsNotNone(self.g._locked(c,self.g.writer,dict(market="KR",account=self.account),"term"))
                ar=c.execute(sa.select(self.g.actions).where(self.g.actions.c.action_key==e.identity.action_key)).mappings().one()
                tr=c.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id=="candidate-tp1")).mappings().one()
                self.assertEqual(("UNCERTAIN",None,None,"UNRESOLVED",None,False),
                    (ar["action_state"],ar["cumulative_filled_qty"],ar["remaining_target_qty"],tr["attempt_state"],tr["cumulative_filled_qty"],tr["authoritative"]))
                # Coherent-looking authoritative zero/remainder cannot replace
                # unknown possible-send action state. Actual preIO locked
                # check rejects, then exact fixture state is restored.
                c.execute(self.g.actions.update().where(self.g.actions.c.action_key==e.identity.action_key).values(cumulative_filled_qty=0,remaining_target_qty=5))
                self.assertIsNone(e.preio._check(c,self.scope,e.identity,self.symbol,"candidate-tp1",1,snapshot,(5,5)))
                c.execute(self.g.actions.update().where(self.g.actions.c.action_key==e.identity.action_key).values(cumulative_filled_qty=ar["cumulative_filled_qty"],remaining_target_qty=ar["remaining_target_qty"]))
            self.assertIsNone(e.preio.arm_selected("candidate-tp1",snapshot))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,self.transport,verified_fresh_quote=True))
            self.assertEqual("FIXTURE_DEDICATED_DISPATCH_ONLY",e.preio.dispatch_fake(permit,self.transport,verified_fresh_quote=True))
            self.assertEqual("FAKE_ACK_OBSERVED",e.preio.dispatch_selected(permit,self.transport))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",e.preio.dispatch_selected(permit,self.transport))
            self.assertEqual(["a","stop","candidate-tp1"],self.transport.requests)
            bound=dict(identity=e.identity,symbol=self.symbol,attempt_id="candidate-tp1",client_key="key-candidate-tp1")
            ack,partial=self.native_candidate_ack_and_book(True)
            with self.assertRaises(SettlementConflict):self.rt.receipts.bind_sell_ack(**bound,receipt=ack)
            with self.assertRaises(SettlementConflict):self.rt.receipts.sell.bind_kr_original_ack(**bound,receipt=ack)
            self.assertEqual("ACK_BOUND_NO_DISPATCH",e.receipts.bind_sell_ack(**bound,receipt=ack))
            wrong_rows=partial.rows[:-1]+(partial.rows[-1]|{"ord_qty":"4","rmn_qty":"2"},)
            with self.assertRaises(SettlementConflict):e.receipts.receive_sell(**bound,broker_order_no="0000000777",
                book=replace(partial,rows=wrong_rows,rows_sha256=raw_rows_digest(wrong_rows)))
            bad=self.corrupt_binding()
            with self.assertRaises(SettlementConflict):e.receipts.receive_sell(**bound,broker_order_no="0000000777",book=partial)
            self.restore_binding(bad)
            part=e.receipts.receive_sell(**bound,broker_order_no="0000000777",book=partial)
            self.assertEqual("APPLIED",e.receipts.drain_sell(part));self.assertEqual("APPLIED",e.receipts.drain_sell(part))
            self.assertEqual((3,True),(self.custody()["holding"],self.custody()["uncertain"]))
            self.assertTrue(self.cashrow()["uncertain"])
            # Old split-commit style PENDING replay with already committed
            # economics. After outer exact read, inject a sidecar corruption
            # inside native settle_atomic just before the original finalizer.
            # Replay does not call apply()/reservation; typed _locked_scope
            # must independently fence it and roll back the injected edit.
            with self.engine.begin() as c:c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==part).values(state="PENDING"))
            import trader.compact_core_v4.settlement_inbox as native_settle
            actual_settle=native_settle.settle_atomic;replay_fault_seen=[]
            def replay_fault(engine,obs,apply,**kw):
                final=kw["finalize_receipt"]
                def corrupt_before_final(conn,observation,replayed):
                    self.assertTrue(replayed);replay_fault_seen.append(True)
                    r=conn.execute(sa.select(e.bindings).where(e.bindings.c.attempt_id=="candidate-tp1")).mappings().one()
                    bad=json.loads(r["body"]);bad["qty"]=4
                    conn.execute(e.bindings.update().where(e.bindings.c.attempt_id=="candidate-tp1").values(body=dump(bad),digest=digest(bad)))
                    return final(conn,observation,replayed)
                return actual_settle(engine,obs,apply,**(kw|{"finalize_receipt":corrupt_before_final}))
            with patch.object(native_settle,"settle_atomic",side_effect=replay_fault):
                with self.assertRaises(SettlementConflict):e.receipts.drain_sell(part)
            self.assertEqual([True],replay_fault_seen)
            with self.engine.connect() as c:
                rr=c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==part)).mappings().one()
                bb=c.execute(sa.select(e.bindings).where(e.bindings.c.attempt_id=="candidate-tp1")).mappings().one()
            self.assertEqual("PENDING",rr["state"]);self.assertEqual(5,json.loads(bb["body"])["qty"]);self.assertEqual(3,self.custody()["holding"])
            self.assertEqual("APPLIED",e.receipts.drain_sell(part));self.assertEqual(3,self.custody()["holding"])
            with self.assertRaises(SettlementConflict):self.rt.receipts.drain_sell(part)
            # Native fill remains valid after first quote invalidates: original
            # historical typed proof, not current quote/custody, owns settlement.
            self.now+=timedelta(seconds=6)
            _,full=self.native_candidate_ack_and_book(False)
            terminal=e.receipts.receive_sell(**bound,broker_order_no="0000000777",book=full)
            self.assertEqual("APPLIED",e.receipts.drain_sell(terminal))
            self.assertEqual("APPLIED",e.receipts.drain_sell(terminal))
            self.assertEqual(terminal,e.receipts.receive_sell(**bound,broker_order_no="0000000777",book=full))
            self.assertEqual("APPLIED",e.receipts.drain_sell(part))
            self.assertEqual((0,True),(self.custody()["holding"],self.custody()["uncertain"]))
            self.assertTrue(self.cashrow()["uncertain"])
            with self.engine.connect() as c:
                rows=c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all()
                a=c.execute(sa.select(self.g.actions).where(self.g.actions.c.action_key==e.identity.action_key)).mappings().one()
                ledger=read_stage_ledger(c,self.g,scope=self.scope,symbol=self.symbol,cycle=e.identity.lifecycle_id,
                    native_lifecycle=self.fixture_native_lifecycle,portfolio_epoch="portfolio-A",contract_sha=self.base["sha256"],
                    outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events,include_runner=True)
            self.assertEqual([("BUY",10,Decimal(250)),("SELL",5,Decimal(120)),("SELL",5,Decimal(130))],sorted(rows))
            self.assertEqual(("SATISFIED",5,None),(a["action_state"],a["cumulative_filled_qty"],a["active_attempt_id"]))
            self.assertEqual("KR_NATIVE_STAGE_ORIGINAL_PROPOSAL_UNPROVEN",ledger.status)
            h=self.custody()
            self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_custody(symbol=self.symbol,expected_revision=h["revision"],
                previous_snapshot_id=h["snapshot_id"],new_snapshot_id="post-candidate-zero",broker_holding=0,broker_orderable=0,verified_fresh_custody=True))
            c=self.cashrow()
            order_witness=dict(fixture_only=True,captured_at=self.now.isoformat(),market="KR",symbol=self.symbol,
                rows=[["0000000123","BUY",10,"250"],["0000000321","SELL",5,"120"],["0000000777","SELL",5,"130"]])
            orders=FinalOrderSnapshot(self.scope,self.now,digest(order_witness),True,(
                FinalOrder(self.symbol,"KRX","0000000123","BUY",10,10,0,0,Decimal(250)),
                FinalOrder(self.symbol,"KRX","0000000321","SELL",5,5,0,0,Decimal(120)),
                FinalOrder(self.symbol,"KRX","0000000777","SELL",5,5,0,0,Decimal(130))))
            reused=FinalBrokerSnapshot(self.scope,self.now,"b"*64,True,True,"KRW",Decimal(999),())
            self.assertEqual("SELL_CASH_SNAPSHOT_REUSED_OR_STALE",self.rt.refresh_sell_cash(
                KRSellCashProof(self.scope,c["snapshot_id"],"candidate-cash",c["revision"],1,orders,reused)))
            unchanged=self.cashrow()
            self.assertEqual((c["revision"],c["snapshot_id"],True),(unchanged["revision"],unchanged["snapshot_id"],unchanged["uncertain"]))
            # Fresh explicitly synthetic original complete broker read at
            # this cutoff, distinct canonical source digest, no KIS I/O.
            balance_witness=dict(fixture_only=True,captured_at=self.now.isoformat(),market="KR",currency="KRW",spendable="999",holdings=[])
            broker=replace(reused,source_digest=digest(balance_witness))
            self.assertNotEqual(reused.source_digest,broker.source_digest)
            self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_sell_cash(
                KRSellCashProof(self.scope,c["snapshot_id"],"candidate-cash",c["revision"],1,orders,broker)))
            self.assertEqual((0,False),(self.custody()["holding"],self.custody()["uncertain"]))
            self.assertEqual((999_000_000,False),(self.cashrow()["spendable_micros"],self.cashrow()["uncertain"]))
            retained=self.registry.read_audit(scope=self.scope,symbol=self.symbol,cycle=e.identity.lifecycle_id,contract_sha=self.original_buy.candidate_sha)
            self.assertEqual(("ORIGINAL_TARGET_AUDIT_ONLY",self.first_target.digest),(retained.status,retained.digest))
            self.assertEqual(3,self.count(self.g.attempts));self.assertEqual(1,self.count(e.bindings))
        print("KR_DEDICATED_CANDIDATE_FAKE_FULL",json.dumps(dict(original_buy_qty=10,original_legacy_stop_qty=5,legacy_tp1_qty=1,
            candidate_frozen_qty=5,candidate_actual_fake_posts=1,candidate_partial=2,candidate_terminal_qty=5,candidate_notional="130",
            final_holding=0,final_broker_fixture_cash="999",reused_cash_source_denied=True,native_legacy_proof_rejected=True,typed_sidecar_fault_rollback=True,
            typed_binding_corruption_denied=True,global_preio_orphan_rollback_negatives=self.preio_negative_count,pending_economic_replay_finalizer_guarded=True,old_stage_reader_fenced=True,immutable_first_target_retained=True,
            independent_real_source=False,actual_real_orders=0),sort_keys=True))

    def test_late_final_account_sql_quote_expiry_keeps_possible_send(self):
        claim,hp,pos,snapshot=self.setup_selected();e=self.executor
        with e.installed():
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",e.reserve(claim,hp,pos,snapshot).status)
            permit=e.preio.arm_selected("candidate-tp1",snapshot);self.assertIsNotNone(permit)
            seen=[]
            def late(conn,cursor,statement,parameters,context,executemany):
                if statement.lstrip().upper().startswith("SELECT") and "cc_v4_iso_balance_poll" in statement.lower():
                    seen.append(1)
                    if len(seen)==2:self.now+=timedelta(seconds=6)
            sa.event.listen(self.engine,"before_cursor_execute",late)
            try:denied=e.preio.dispatch_selected(permit,self.transport)
            finally:sa.event.remove(self.engine,"before_cursor_execute",late)
            self.assertEqual(2,len(seen));self.assertEqual("FIXTURE_FINAL_NATIVE_QUOTE_FENCED",denied)
            self.assertEqual("PERMIT_INVALID_OR_SPENT",e.preio.dispatch_selected(permit,self.transport))
            self.assertEqual(["a","stop"],self.transport.requests)
            with self.engine.connect() as c:
                j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="candidate-tp1")).mappings().one()
                t=c.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id=="candidate-tp1")).mappings().one()
            self.assertEqual(("POSSIBLE_SEND","UNRESOLVED"),(j["status"],t["attempt_state"]))
            self.assertEqual(0,self.count(self.g.local_no_send));self.assertEqual(2,self.count(self.g.reservations))
            self.assertEqual(1,self.count(e.bindings))
        print("KR_CANDIDATE_LATE_FINAL_SQL_FIXTURE",json.dumps(dict(final_account_selects=2,late_quote_fenced=True,
            candidate_fake_posts=0,permit_spent=True,possible_send_retained=True,unresolved_claim=True,no_send_release=False),sort_keys=True))

    def test_late_final_account_ttl_expiry_no_retry(self):
        claim,hp,pos,snapshot=self.setup_selected();e=self.executor
        with e.installed():
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",e.reserve(claim,hp,pos,snapshot).status)
            permit=e.preio.arm_selected("candidate-tp1",snapshot);self.assertIsNotNone(permit)
            seen=[]
            def late(conn,cursor,statement,parameters,context,executemany):
                if statement.lstrip().upper().startswith("SELECT") and "cc_v4_iso_balance_poll" in statement.lower():
                    seen.append(1)
                    if len(seen)==2:self.now+=timedelta(seconds=31)
            sa.event.listen(self.engine,"before_cursor_execute",late)
            try:denied=e.preio.dispatch_selected(permit,self.transport)
            finally:sa.event.remove(self.engine,"before_cursor_execute",late)
            self.assertEqual(2,len(seen));self.assertEqual("FINAL_BALANCE_NO_TRANSPORT_RECORDED",denied)
            self.assertEqual("PERMIT_INVALID_OR_SPENT",e.preio.dispatch_selected(permit,self.transport))
            self.assertEqual(["a","stop"],self.transport.requests)
            with self.engine.connect() as c:
                j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="candidate-tp1")).mappings().one()
                t=c.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id=="candidate-tp1")).mappings().one()
            self.assertEqual(("PROVEN_NO_TRANSPORT_BALANCE","UNRESOLVED"),(j["status"],t["attempt_state"]))
            self.assertEqual(1,self.count(e.bindings));self.assertEqual(2,self.count(self.g.reservations))
            self.assertEqual(0,self.count(self.g.local_no_send))
        print("KR_CANDIDATE_LATE_BALANCE_TTL_FIXTURE",json.dumps(dict(final_account_selects=2,actual_balance_expiry=True,
            native_no_transport_marker=True,candidate_fake_posts=0,claim_retained=True,retry_not_enabled=True),sort_keys=True))

    def test_late_final_account_sql_session_boundary(self):
        self.late_session_fixture=True
        claim,hp,pos,snapshot=self.setup_selected();e=self.executor
        with e.installed():
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",e.reserve(claim,hp,pos,snapshot).status)
            permit=e.preio.arm_selected("candidate-tp1",snapshot);self.assertIsNotNone(permit)
            seen=[]
            def late(conn,cursor,statement,parameters,context,executemany):
                if statement.lstrip().upper().startswith("SELECT") and "cc_v4_iso_balance_poll" in statement.lower():
                    seen.append(1)
                    if len(seen)==2:self.now+=timedelta(seconds=3)
            sa.event.listen(self.engine,"before_cursor_execute",late)
            try:denied=e.preio.dispatch_selected(permit,self.transport)
            finally:sa.event.remove(self.engine,"before_cursor_execute",late)
            self.assertEqual(2,len(seen));self.assertEqual("FIXTURE_FINAL_NATIVE_QUOTE_FENCED",denied)
            self.assertFalse(self.rt._protection.window.allows(self.scope,claim.lane,self.now))
            self.assertLessEqual(self.now-claim.item.event.observed_at,timedelta(seconds=5))
            self.assertEqual(["a","stop"],self.transport.requests)
            with self.engine.connect() as c:j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="candidate-tp1")).mappings().one()
            self.assertEqual("POSSIBLE_SEND",j["status"]);self.assertEqual(0,self.count(self.g.local_no_send))
        print("KR_CANDIDATE_LATE_SESSION_FIXTURE",json.dumps(dict(final_account_selects=2,session_closed=True,quote_age_within_5s=True,
            candidate_fake_posts=0,possible_send_retained=True),sort_keys=True))

    def test_native_hard_soft_other_priority_preserved(self):
        claim,hp,pos,_=self.setup_selected();e=self.executor
        self.assertTrue(self.rt._inbox.finish(claim))
        with e.installed():
            first,hp,snapshot=self.current_price(24,25,12349,5)
            pos=self.position(5)
            decision=evaluate_kr_pb1_paper_stop36(pos,mark=24.,env="practice",strategy_owner="pb1_pullback_close",tick_id="new-soft1")
            self.assertEqual(0,decision.sell_qty)
            self.assertIn("FIXTURE_NATIVE_PRIORITY_OR_THRESHOLD_NOT_TP1",e.reserve(first,hp,pos,snapshot,tick="new-soft1").status)
            self.assertTrue(self.rt._inbox.finish(first))
            second,hp,snapshot=self.current_price(24,25,12350,5);pos["position_meta"]=decision.update_meta
            orig,_=e.legacy_proposal(second,hp,pos,"new-soft2")
            self.assertEqual("KR_PB1_SOFT_STOP_3PCT",orig.proof.reason)
            self.assertIn("FIXTURE_NATIVE_PRIORITY_OR_THRESHOLD_NOT_TP1",e.reserve(second,hp,pos,snapshot,tick="new-soft2").status)
            self.assertTrue(self.rt._inbox.finish(second))
            hard,hp,snapshot=self.current_price(22,23,12351,5)
            hardpos=self.position(5)
            orig,_=e.legacy_proposal(hard,hp,hardpos,"new-hard")
            self.assertEqual("EXIT_HARD_STOP",orig.proof.reason)
            self.assertIn("FIXTURE_NATIVE_PRIORITY_OR_THRESHOLD_NOT_TP1",e.reserve(hard,hp,hardpos,snapshot,tick="new-hard").status)
            self.assertEqual(0,self.count(e.bindings));self.assertEqual(2,self.count(self.g.actions))
            # The genuine original native hard-stop path is still enabled
            # through the scoped selector; it is not the selected experiment.
            real=self.rt.reserve_pb1_protection(hard,attempt_id="original-hard",client_order_key="original-hard-key",
                writer_term=1,custody_snapshot_id=snapshot,verified_fresh_custody=True,
                **e.native_args(hard,hp,hardpos,"new-hard",False))
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",real.status)
            self.assertEqual(5,real.qty);self.assertEqual(0,self.count(e.bindings))
            self.assertEqual(["a","stop"],self.transport.requests)
        print("KR_CANDIDATE_PRIORITY_FIXTURE",json.dumps(dict(soft_priority=True,hard_priority=True,original_hard_reserved=5,
            experimental_sell_posts=0,native_legacy_path_preserved=True),sort_keys=True))
