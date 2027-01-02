"""Actual same-day native V2 TP2/3 behind explicit new typed KEEP25 prefix.
Runner remains original post-entry completed-day HOLD; no future stage order.
"""
from datetime import timedelta,datetime
from decimal import Decimal
from dataclasses import replace
from unittest.mock import patch
from zoneinfo import ZoneInfo
import json
import sqlalchemy as sa
from test_kr_tp1_keep25_fixture import KRKeep25Fixture
from kr_tp1_keep25_fixture import KRKeep25FakeFixture
from kr_tp1_selected_cancel_fixture import FillCapture,ATTEMPT,CLIENT,PARENT,one
from kr_tp1_typed_downstream_fixture import KRDownstreamRootAudit,KRDownstreamFixture,StageExecutionFixture,SPECS
from tp1_common_orderless_continuation import dump,digest
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.kr_pb1_native_proposal import KRRunnerDailyProof,kr_proof_digest
from trader.compact_core_v4.kr_tp_stage_ledger import read_stage_ledger,stage_identity
from trader.kr.us_v3_runner_active import evaluate_kr_v3_runner
from trader.settlement.schema import applications,evidence
from trader.compact_core_v4.settlement_inbox import _decode_sell_receipt
from trader.settlement.core import SettlementConflict,canonical_settlement_key,_evidence_id

class KRDownstreamNativeFixture(KRKeep25Fixture):
    def tearDown(self):
        if hasattr(self,"manager"):self.manager.meta.drop_all(self.engine)
        super().tearDown()

    def first_actual(self):
        claim,hp,snapshot=self.setup_keep();self.executor=KRKeep25FakeFixture(self);e=self.executor
        self.cancel_audit=KRDownstreamRootAudit(e);root=self.cancel_audit
        with e.installed():
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",e.reserve(claim,hp,self.position(10),snapshot).status)
            permit=e.preio.arm_selected(ATTEMPT,snapshot);self.assertIsNotNone(permit)
            self.assertEqual("FAKE_ACK_OBSERVED",e.preio.dispatch_selected(permit,self.transport))
            bound=dict(identity=e.identity,symbol=self.symbol,attempt_id=ATTEMPT,client_key=CLIENT)
            ack,book=self.make_keep_ack_book()
            self.assertEqual("ACK_BOUND_NO_DISPATCH",e.receipts.bind_sell_ack(**bound,receipt=ack))
            self.now+=timedelta(seconds=2)
            rr=e.receipts.receive_sell(**bound,broker_order_no=PARENT,book=book)
            self.assertEqual("APPLIED",e.receipts.drain_sell(rr))
            h=self.custody();cap=FillCapture(rr,book,ack,self.now,h["snapshot_id"],h["revision"])
            native=self.fresh(8);_,stage,prefix=root.audit(cap,balance=native)
            self.assertEqual("TP2",stage.next_stage)
        self.manager=KRDownstreamFixture(e,root,cap);return cap,prefix

    def sources(self,spec,out,mark):
        m=self.manager
        with self.engine.connect() as c:j=one(c,self.g.dispatch_journal,attempt_id=spec.attempt)
        submitted=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"])
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            submitted+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":spec.odno}})
        row=dict(pdno=self.symbol,ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="01",ord_dvsn_cd="01",
            ord_qty=str(out.qty),tot_ccld_qty=str(out.qty),tot_ccld_amt=str(out.qty*mark),avg_prvs=str(mark),
            odno=spec.odno,ord_tmd=submitted.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),
            market="J",rmn_qty="0",cncl_cfrm_qty="0",rjct_qty="0")
        rows=tuple(m.prior_rows(spec))+(row,)
        book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",True,True,
            "fixture-complete-"+spec.stage,1,rows,raw_rows_digest(rows))
        return ack,book

    def generic_denied(self,stage,holding,snapshot):
        spec=SPECS[stage]
        ident=stage_identity(self.scope,self.ident.lifecycle_id,stage)
        out=self.g.reserve_sell(scope=self.scope,identity=ident,symbol=self.symbol,attempt_id="raw-"+stage,
            client_order_key="raw-key-"+stage,qty=1,writer_term=1,custody_snapshot_id=snapshot,verified_fresh_custody=True)
        self.assertEqual("FIXTURE_TYPED_DOWNSTREAM_ONLY",out.status)

    def test_actual_typed_legacy_tp2_tp3_and_same_day_runner_hold(self):
        cap,first_prefix=self.first_actual();m=self.manager
        initial=m.read_current()
        self.assertEqual(("KR_TYPED_PREFIX_AUDIT_ONLY","TP2",8),(initial.status,initial.next_stage,initial.holding))
        self.assertEqual(first_prefix,initial.first_prefix)
        self.assertNotEqual(initial.digest,self.base["sha256"]);self.assertNotEqual(initial.digest,first_prefix.digest)
        sources={};receivers={}
        with m.installed():
            for idx,stage,holding,next_holding,qty in ((2,"TP2",8,6,2),(3,"TP3",6,5,1)):
                spec=SPECS[stage];claim,hp,snapshot=self.current_price(28,29,12346+idx,holding)
                prior=m.read_current();self.assertEqual((stage,holding),(prior.next_stage,prior.holding))
                self.generic_denied(stage,holding,snapshot)
                # Exact original source chain, stage guard compare under same
                # writer after pre-proposal. Post-reserve binding fault rolls
                # native action/reservation and linked event back together.
                if stage=="TP2":
                    def fault():raise RuntimeError("fixture typed downstream binding fault")
                    with self.assertRaisesRegex(RuntimeError,"fixture typed downstream binding fault"):
                        m.reserve_stage(spec,claim,hp,snapshot,fault=fault)
                    self.assertEqual("CLAIMED",self.event_row(claim)["state"])
                    self.assertEqual(0,self.count(m.bindings));self.assertEqual(2,self.count(self.g.actions))
                out=m.reserve_stage(spec,claim,hp,snapshot)
                self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",qty,stage_identity(self.scope,self.ident.lifecycle_id,stage)),
                    (out.status,out.qty,out.identity))
                with self.engine.connect() as c:
                    proof=one(c,self.rt._sell.outcomes,attempt_id=spec.attempt)["native_kr_proof"]
                    side=one(c,m.bindings,attempt_id=spec.attempt)
                self.assertEqual(("KR_PB1_NATIVE_PROTECTION_V2",self.base["sha256"],prior.digest),
                    (proof["kind"],proof["contract_sha"],proof["stage_ledger_digest"]))
                ex=StageExecutionFixture(m,spec);receivers[stage]=ex
                self.assertIsNone(self.rt.arm_sell(identity=out.identity,symbol=self.symbol,attempt_id=spec.attempt,writer_term=1,
                    custody_snapshot_id=snapshot,verified_fresh_quote=True))
                # Coherent stage predecessor marker rehash is not native proof.
                with self.engine.begin() as c:
                    bad=json.loads(side["body"]);bad["predecessor"]="a"*64
                    c.execute(m.bindings.update().where(m.bindings.c.attempt_id==spec.attempt).values(body=dump(bad),digest=digest(bad)))
                self.assertIsNone(ex.preio.arm_selected(spec.attempt,snapshot))
                with self.engine.begin() as c:c.execute(m.bindings.update().where(m.bindings.c.attempt_id==spec.attempt).values(body=side["body"],digest=side["digest"]))
                # Coherently rehashed original V2 proof plus fixture binding
                # cannot create an arbitrary typed predecessor or new kind.
                for edits in ({"stage_ledger_digest":"c"*64},{"kind":"KR_PB1_NATIVE_SELECTIVE_TP1_FIXTURE_V1"}):
                    forged=proof|edits
                    changed=json.loads(side["body"]);changed["predecessor"]=forged["stage_ledger_digest"]
                    changed["native_proof_digest"]=kr_proof_digest(forged)
                    with self.engine.begin() as c:
                        c.execute(self.rt._sell.outcomes.update().where(self.rt._sell.outcomes.c.attempt_id==spec.attempt)
                            .values(native_kr_proof=forged,native_kr_proof_digest=kr_proof_digest(forged)))
                        c.execute(m.bindings.update().where(m.bindings.c.attempt_id==spec.attempt).values(body=dump(changed),digest=digest(changed)))
                    self.assertIsNone(ex.preio.arm_selected(spec.attempt,snapshot))
                    with self.engine.begin() as c:
                        c.execute(self.rt._sell.outcomes.update().where(self.rt._sell.outcomes.c.attempt_id==spec.attempt)
                            .values(native_kr_proof=proof,native_kr_proof_digest=kr_proof_digest(proof)))
                        c.execute(m.bindings.update().where(m.bindings.c.attempt_id==spec.attempt).values(body=side["body"],digest=side["digest"]))
                with self.engine.begin() as c:c.execute(self.g.actions.update().where(self.g.actions.c.action_key==out.identity.action_key)
                    .values(trade_date=self.scope.trading_date-timedelta(days=1)))
                self.assertIsNone(ex.preio.arm_selected(spec.attempt,snapshot))
                with self.engine.begin() as c:c.execute(self.g.actions.update().where(self.g.actions.c.action_key==out.identity.action_key)
                    .values(trade_date=self.scope.trading_date))
                with self.engine.begin() as c:c.execute(self.g.dispatch_journal.insert().values(attempt_id="orphan-downstream-"+stage,
                    token_digest="e"*64,action_key="e"*64,writer_term=1,snapshot_id="unmatched",status="POSSIBLE_SEND",kr_native_intent=None))
                self.assertIsNone(ex.preio.arm_selected(spec.attempt,snapshot))
                with self.engine.begin() as c:c.execute(self.g.dispatch_journal.delete().where(self.g.dispatch_journal.c.attempt_id=="orphan-downstream-"+stage))
                permit=ex.preio.arm_selected(spec.attempt,snapshot);self.assertIsNotNone(permit)
                self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,self.transport,verified_fresh_quote=True))
                self.assertEqual("FAKE_ACK_OBSERVED",ex.preio.dispatch_selected(permit,self.transport))
                self.assertEqual("PERMIT_INVALID_OR_SPENT",ex.preio.dispatch_selected(permit,self.transport))
                ack,book=self.sources(spec,out,28);m.acks[stage]=ack;m.books[stage]=book
                bound=dict(identity=out.identity,symbol=self.symbol,attempt_id=spec.attempt,client_key=spec.client)
                self.assertEqual("ACK_BOUND_NO_DISPATCH",ex.receipts.bind_sell_ack(**bound,receipt=ack))
                # ACK alone cannot complete stage or open next.
                self.assertEqual("KR_TYPED_PREFIX_UNPROVEN",m.read_current().status)
                with self.assertRaises(SettlementConflict):self.rt.receipts.receive_sell(**bound,broker_order_no=spec.odno,book=book)
                if qty>1:
                    rows=book.rows[:-1]+(book.rows[-1]|{"tot_ccld_qty":"1","tot_ccld_amt":"28","rmn_qty":str(qty-1)},)
                    partial=replace(book,rows=rows,rows_sha256=raw_rows_digest(rows))
                    with self.assertRaises(SettlementConflict):ex.receipts.receive_sell(**bound,broker_order_no=spec.odno,book=partial)
                    self.assertEqual("KR_TYPED_PREFIX_UNPROVEN",m.read_current().status)
                self.now+=timedelta(seconds=2)
                rr=ex.receipts.receive_sell(**bound,broker_order_no=spec.odno,book=book)
                if stage=="TP2":
                    # Persisted coherent zero app alone, then exact app+evidence,
                    # are both denied outside the native actual apply callback.
                    with self.engine.connect() as c:
                        receipt=one(c,self.g.receipts,digest=rr)
                        _,_,obs,_,_=_decode_sell_receipt(receipt,rr)
                    fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
                        "client_order_key","broker_trade_date","exchange","side","currency")
                    scope={f:getattr(obs,f) for f in fields};key=canonical_settlement_key(obs);eid=_evidence_id(obs)
                    app_values=dict(**scope,settlement_key=key,requested_qty=obs.requested_qty,
                        applied_qty=0,applied_notional=Decimal(0),priced_qty=0,price_status="PRICE_PENDING",settlement_status="QUANTITY_PENDING")
                    ev_values=dict(**scope,evidence_id=eid,settlement_key=key,broker_order_no=obs.broker_order_no,
                        evidence_type=obs.evidence_type,evidence_digest=obs.evidence_digest,confirmed_cumulative_qty=obs.cumulative_qty,
                        execution_price=obs.execution_price,execution_qty=obs.execution_qty)
                    with self.engine.begin() as c:c.execute(applications.insert().values(**app_values))
                    with self.assertRaises(SettlementConflict):ex.receipts.drain_sell(rr)
                    with self.engine.begin() as c:c.execute(evidence.insert().values(**ev_values))
                    with self.assertRaises(SettlementConflict):ex.receipts.drain_sell(rr)
                    self.assertIsNone(m.atomic_apply.get());self.assertEqual(holding,self.custody()["holding"])
                    with self.engine.begin() as c:
                        self.assertEqual("PENDING",one(c,self.g.receipts,digest=rr)["state"])
                        self.assertEqual(0,one(c,self.g.reservations,attempt_id=spec.attempt)["filled"])
                        c.execute(evidence.delete().where(evidence.c.evidence_id==eid))
                        c.execute(applications.delete().where(applications.c.settlement_key==key))
                    # Race-shaped app-only row appears after actual outer
                    # receipt read and immediately before original atomic
                    # insertion. Native application ON CONFLICT rowcount=0
                    # (actual original txn); evidence=1 cannot certify both.
                    import trader.compact_core_v4.settlement_inbox as native_settle
                    old_atomic=native_settle.settle_atomic;seen_race=[]
                    def race(engine,observation,apply,**kw):
                        seen_race.append(True)
                        with engine.begin() as c:c.execute(applications.insert().values(**app_values))
                        return old_atomic(engine,observation,apply,**kw)
                    with patch.object(native_settle,"settle_atomic",side_effect=race):
                        with self.assertRaisesRegex(SettlementConflict,"FIXTURE_DOWNSTREAM_ATOMIC_INSERT_WITNESS_UNPROVEN"):
                            ex.receipts.drain_sell(rr)
                    self.assertEqual([True],seen_race);self.assertEqual(holding,self.custody()["holding"])
                    with self.engine.begin() as c:
                        self.assertEqual(0,one(c,applications,settlement_key=key)["applied_qty"])
                        self.assertIsNone(one(c,evidence,evidence_id=eid))  # original evidence insert rolled back
                        self.assertEqual(0,one(c,self.g.reservations,attempt_id=spec.attempt)["filled"])
                        c.execute(applications.delete().where(applications.c.settlement_key==key))
                self.assertEqual("APPLIED",ex.receipts.drain_sell(rr))
                self.assertIsNone(m.atomic_apply.get())
                # Original native PENDING-but-economics-applied replay must
                # still verify typed predecessor with same writer finalizer.
                if stage=="TP2":
                    with self.engine.begin() as c:c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==rr).values(state="PENDING"))
                    import trader.compact_core_v4.settlement_inbox as native_settle
                    original=native_settle.settle_atomic;seen=[]
                    def replay_fault(engine,obs,apply,**kw):
                        final=kw["finalize_receipt"]
                        def bad_final(c,observation,replayed):
                            self.assertTrue(replayed);seen.append(True)
                            now=one(c,m.bindings,attempt_id=spec.attempt);b=json.loads(now["body"]);b["first_prefix"]="b"*64
                            c.execute(m.bindings.update().where(m.bindings.c.attempt_id==spec.attempt).values(body=dump(b),digest=digest(b)))
                            return final(c,observation,replayed)
                        return original(engine,obs,apply,**(kw|{"finalize_receipt":bad_final}))
                    with patch.object(native_settle,"settle_atomic",side_effect=replay_fault):
                        with self.assertRaises(SettlementConflict):ex.receipts.drain_sell(rr)
                    self.assertEqual([True],seen)
                    with self.engine.connect() as c:
                        self.assertEqual("PENDING",one(c,self.g.receipts,digest=rr)["state"])
                        self.assertEqual(side["digest"],one(c,m.bindings,attempt_id=spec.attempt)["digest"])
                    self.assertEqual("APPLIED",ex.receipts.drain_sell(rr))
                self.assertEqual("APPLIED",ex.receipts.drain_sell(rr))
                h=self.custody();self.assertEqual((next_holding,True),(h["holding"],h["uncertain"]))
                m.closed[stage]=FillCapture(rr,book,ack,self.now,h["snapshot_id"],h["revision"]);sources[stage]=rr
                self.assertEqual("KR_TYPED_PREFIX_UNPROVEN",m.read_current().status)
                self.fresh(next_holding)
                later=m.read_current()
                self.assertEqual(("KR_TYPED_PREFIX_AUDIT_ONLY","TP3" if idx==2 else None,next_holding),
                    (later.status,later.next_stage,later.holding))
                self.assertEqual(idx,len(later.states));self.assertNotEqual(prior.digest,later.digest)
                self.assertFalse(later.stage_authorized);self.assertFalse(later.order_authorized)
            final=m.read_current();self.assertEqual({"TP1","TP2","TP3"},set(final.states))
            # Historical exact original TP2 APPLIED after later complete TP3
            # revalidates both typed predecessor and current closed inventory.
            self.assertEqual("APPLIED",receivers["TP2"].receipts.drain_sell(sources["TP2"]))
            with self.engine.connect() as c:
                l=read_stage_ledger(c,self.g,scope=self.scope,symbol=self.symbol,cycle=self.ident.lifecycle_id,
                    native_lifecycle=self.fixture_native_lifecycle,portfolio_epoch="portfolio-A",contract_sha=self.base["sha256"],
                    outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events,include_runner=True)
            self.assertEqual("KR_NATIVE_STAGE_ORIGINAL_PROPOSAL_UNPROVEN",l.status)
            # Original entry day remains the actual BUY day, no earlier
            # date forged to make a Runner sell. Completed bars all before
            # that true day, therefore high after entry is missing.
            rows=tuple(dict(date=(self.scope.trading_date-timedelta(days=n)).isoformat(),high=32.5,low=31.25,close=31.75)
                for n in range(45,0,-1) if (self.scope.trading_date-timedelta(days=n)).weekday()<5)
            daily=KRRunnerDailyProof(self.scope,self.symbol,self.ident.lifecycle_id,"kis",rows,kr_proof_digest(rows),True)
            pos=self.position(5)|{"entry_date":self.original_buy.context.identity.trade_date.isoformat()}
            pure=evaluate_kr_v3_runner(contract=self.base,stage_states=final.states,position=pos,verified_entry_price=25,
                executable_price=28,holding_qty=5,orderable_qty=5,completed_daily=list(rows),completed_daily_source="kis",
                today=self.scope.trading_date,unresolved_sell=False)
            self.assertEqual(("HOLD","V3_POST_ENTRY_KIS_HIGH_MISSING"),(pure["action"],pure["reason"]))
            claim,hp,snapshot=self.current_price(28,29,12355,5)
            out=m.probe_runner_same_day(claim,hp,snapshot,daily)
            self.assertEqual(("KR_NATIVE_RUNNER_NOT_TRIGGERED",0),(out.status,out.qty))
            self.assertEqual(4,self.count(self.g.actions));self.assertEqual(4,self.count(self.g.attempts))
        self.assertEqual(["a",ATTEMPT,"keep-tp2","keep-tp3"],self.transport.requests)
        with self.engine.connect() as c:
            self.assertEqual([("BUY",10,Decimal(250)),("SELL",1,Decimal(28)),("SELL",2,Decimal(54)),("SELL",2,Decimal(56))],
                sorted(c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all()))
        print("KR_TYPED_DOWNSTREAM_NATIVE_FIXTURE",json.dumps(dict(actual_buy=10,typed_tp1=2,native_v2_tp2=2,native_v2_tp3=1,
            remaining_holding=5,actual_fake_sell_posts=3,actual_real_orders=0,same_day_runner="V3_POST_ENTRY_KIS_HIGH_MISSING",
            predecessor_digest_typed=True,legacy_contract_unchanged=True,pending_replay_fault_rollback=True,
            persisted_atomic_placeholder_denied=True,app_only_race_insert_witness_denied=True,
            direct_generic_and_legacy_fenced=True,stage_authorized=False),sort_keys=True))

    def test_actual_hard_stop_unblocked_by_bad_typed_stage_prefix(self):
        cap,first_prefix=self.first_actual();m=self.manager
        with self.engine.begin() as c:
            target=c.execute(sa.select(self.registry.targets)).mappings().one()
            c.execute(self.registry.targets.update().values(digest="0"*64))
        self.assertEqual("KR_TYPED_PREFIX_UNPROVEN",m.read_current().status)
        with m.installed():
            claim,hp,snapshot=self.current_price(22,23,12400,8)
            result=m.reserve_stage(SPECS["TP2"],claim,hp,snapshot)
            self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",8,"SELL:HARD_STOP:FULL_EXIT"),
                (result.status,result.qty,result.identity.action))
        with self.engine.begin() as c:c.execute(self.registry.targets.update().values(digest=target["digest"]))
        self.assertEqual(["a",ATTEMPT],self.transport.requests)
        self.assertEqual(3,self.count(self.g.actions));self.assertEqual(0,self.count(m.bindings))
        print("KR_TYPED_DOWNSTREAM_HARD_PRIORITY_FIXTURE",json.dumps(dict(bad_typed_prefix=True,actual_native_hard_reserved=8,
            hard_fake_posts=0,stage_binding=0,actual_real_orders=0),sort_keys=True))
