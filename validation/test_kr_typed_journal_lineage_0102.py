"""Validation-only actual typed journal writer and bounded pristine guard.
No production schema/order authority or old history backfill.
"""
from copy import deepcopy
from datetime import datetime,timedelta
from decimal import Decimal
from hashlib import sha256
from threading import Event
from time import monotonic
from unittest.mock import patch
import json,os
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.decision_payload import encode
from trader.settlement.schema import applications,evidence
from trader.compact_core_v4 import native_journal_lineage_diagnostic as lin
from test_kr_active_callback_continuation_0102 import ActiveReadingObservation,NAMES,TARGET,canonical,MODE
from test_kr_journal_predicate_sql_0102 import old_read

CASE=os.environ["KR_TYPED_LINEAGE_CASE"]
class TypedLineageCurrent(ActiveReadingObservation):
    def setUp(self):
        super().setUp()
        self.lineage=lin._JournalLineageFixture(self.h.g);self.lineage.install();self.cont.enable_journal_lineage_fixture(self.lineage)
        self.arm_rows={};self.mutation_seen=False;self.lineage_checks=[]
        old_debt=self.lineage.debt
        def observe(c,j,**keys):
            value=old_debt(c,j,**keys)
            self.lineage_checks.append(value);return value
        p=patch.object(self.lineage,"debt",side_effect=observe);p.start();self.addCleanup(p.stop)
        orig_buy=self.rt._buy_fence.arm
        def buy_arm(**kw):
            external=kw["kr_native_intent"];original=deepcopy(external)
            if CASE=="mutation":
                orig_check=self.rt._buy_fence._check
                def mutate(c,p,risk_now=None):
                    self.assertIsNot(p.kr_native_intent,external)
                    external["symbol"]="999999";external["client_key"]="external-mutated"
                    self.assertEqual(original,p.kr_native_intent)
                    self.mutation_seen=True
                    return orig_check(c,p,risk_now)
                with patch.object(self.rt._buy_fence,"_check",side_effect=mutate):permit=orig_buy(**kw)
                self.assertTrue(self.mutation_seen)
                self.assertEqual(("999999","external-mutated"),(external["symbol"],external["client_key"]))
                self.assertEqual(original,permit.kr_native_intent)
            else:permit=orig_buy(**kw)
            if permit is not None:
                row=self.read_journal(kw["attempt_id"]);self.assertEqual("POSSIBLE_SEND",row["status"])
                self.assertEqual(original,row["kr_native_intent"]);self.verify_typed_row(row)
                self.arm_rows[kw["attempt_id"]]=row
            return permit
        p=patch.object(self.rt._buy_fence,"arm",side_effect=buy_arm);p.start();self.addCleanup(p.stop)
        orig_sell=self.rt._sell_fence.arm
        def sell_arm(**kw):
            permit=orig_sell(**kw)
            if permit is not None:
                row=self.read_journal(kw["attempt_id"]);self.assertEqual("POSSIBLE_SEND",row["status"])
                self.verify_typed_row(row);self.arm_rows[kw["attempt_id"]]=row
            return permit
        p=patch.object(self.rt._sell_fence,"arm",side_effect=sell_arm);p.start();self.addCleanup(p.stop)
    def read_journal(self,attempt):
        with self.h.engine.connect() as c:return dict(c.execute(sa.select(self.h.g.dispatch_journal).where(
            self.h.g.dispatch_journal.c.attempt_id==attempt)).mappings().one())
    def verify_typed_row(self,row):
        self.assertEqual(lin.VERSION,row["lineage_version"])
        cap=lin.capture_intent(row["kr_native_intent"]);self.assertIsNotNone(cap)
        self.assertEqual((cap.canonical.decode(),cap.digest),(row["lineage_canonical"],row["lineage_sha256"]))
        body=cap.payload()
        self.assertEqual((row["attempt_id"],row["action_key"]), (body["attempt_id"],body["action_key"]))
        for k,col in (("market","lineage_market"),("account_scope","lineage_account"),("trading_epoch_id","lineage_epoch"),
            ("trade_date","lineage_trade_date"),("strategy_owner","lineage_owner"),("position_cycle_id","lineage_lifecycle"),
            ("symbol","lineage_symbol"),("client_key","lineage_client"),("side","lineage_side"),("requested_qty","lineage_qty")):
            self.assertEqual(body[k],row[col],col)
        self.assertEqual(body.get("event_id"),row["lineage_event"])
        self.assertEqual(1,row["writer_term"])
    def insert_exact_native_journal_orphan(self):
        if CASE!="legacy_malformed":return super().insert_exact_native_journal_orphan()
        # Genuine lexical PG JSON counterexample from preceding diagnostic:
        # old Python loop sees valid foreign and skips, but unversioned raw
        # cannot establish exact typed lineage. New selected guard denies.
        h=self.h;g=h.g;claim=self.target_claim
        attempt="legacy-foreign-unknown";action="9"*64
        raw=dict(market="US",account_scope="foreign-scope",symbol="OTHER",client_key="lexical\x00client",
            position_cycle_id="foreign-cycle",attempt_id=attempt,action_key=action,side="UNKNOWN")
        with h.engine.begin() as c:
            self.assertEqual(1,g._locked(c,g.writer,dict(market="KR",account=h.account),"term")["term"])
            c.execute(g.dispatch_journal.insert().values(attempt_id=attempt,token_digest="8"*64,action_key=action,
                writer_term=1,snapshot_id="snap",status="POSSIBLE_SEND",kr_native_intent=raw))
            # Exact old guard logical predicate false: only legitimate sibling
            # native row and valid foreign raw body. New typed gate is explicitly
            # stronger UNKNOWN debt even if legacy foreign would previously skip.
            self.assertFalse(old_read(c,g.dispatch_journal,dict(account=h.account,symbol=TARGET,
                client="key-a",cycle=h.buy_ident.lifecycle_id,event=claim.identity,attempt="a",action=h.buy_ident.action_key)))
            self.assertTrue(lin.debt_exists(c,g.dispatch_journal,account=h.account,symbol=TARGET,client="key-a",
                cycle=h.buy_ident.lifecycle_id,event=claim.identity,attempt="a",action=h.buy_ident.action_key))
        self.journal_orphan=(attempt,raw)
    def immutability_faults(self):
        # After actual lifecycle and owner stop: no real external operations.
        g=self.h.g;j=g.dispatch_journal
        attempt=next(iter(self.arm_rows));before=self.read_journal(attempt)
        body=dict(before["kr_native_intent"]);body["symbol"]="999999"
        cap=lin.capture_intent(body);self.assertIsNotNone(cap)
        faults=(("raw-only",j.update().where(j.c.attempt_id==attempt).values(kr_native_intent=body)),
            ("coherent-rehash",j.update().where(j.c.attempt_id==attempt).values(kr_native_intent=body,
                lineage_symbol="999999",lineage_canonical=cap.canonical.decode(),lineage_sha256=cap.digest)),
            ("strip",j.update().where(j.c.attempt_id==attempt).values(lineage_version=None,lineage_sha256=None)),
            ("outer",j.update().where(j.c.attempt_id==attempt).values(action_key="7"*64)),
            ("delete",j.delete().where(j.c.attempt_id==attempt)),
            ("partial-insert",j.insert().values(attempt_id="partial-typed-fault",action_key="6"*64,
                token_digest="5"*64,writer_term=1,snapshot_id="snap",status="POSSIBLE_SEND",
                kr_native_intent=body,lineage_version=lin.VERSION)))
        out=[]
        with self.h.engine.begin() as c:
            for label,stmt in faults:
                try:
                    with c.begin_nested():c.execute(stmt)
                except sa.exc.IntegrityError as exc:
                    code=getattr(exc.orig,"pgcode",None);out.append((label,code))
                    self.assertEqual("23514" if label=="partial-insert" else "23000",code)
                else:self.fail("immutable typed lineage fault accepted: "+label)
        self.assertEqual(before,self.read_journal(attempt));return out
    def test_current_typed_lineage(self):
        self.assertIn(CASE,("coherent","mutation","journal_orphan","legacy_malformed"))
        self.assertEqual("coherent" if CASE in ("coherent","mutation") else "journal_orphan",MODE)
        self.test_active_same_callback()
        expected=2 if CASE in ("coherent","mutation") else 1
        self.assertEqual(expected,len(self.arm_rows))
        for attempt,before in self.arm_rows.items():
            after=self.read_journal(attempt);self.verify_typed_row(after)
            self.assertEqual("FAKE_ACK_LOST",after["status"])
            self.assertEqual({k:v for k,v in before.items() if k!="status"},{k:v for k,v in after.items() if k!="status"})
        self.assertEqual(CASE=="mutation",self.mutation_seen)
        faults=self.immutability_faults()
        self.assertEqual([CASE not in ("coherent","mutation")],self.lineage_checks)
        if CASE in ("journal_orphan","legacy_malformed"):
            row=self.read_journal(self.journal_orphan[0]);self.assertIsNone(row["lineage_version"])
        print("KR_TYPED_LINEAGE_CURRENT "+canonical(dict(case=CASE,holds=self.load,typed_original_arms=expected,
            bounded_debt=self.lineage_checks,mutation_isolated=self.mutation_seen,immutable_faults=faults,
            target_fake=1 if expected==2 else 0,sibling_fake=1,source_auth=False,actual_orders=0,production=False)))

class TypedLineageArmRollback(TypedLineageCurrent):
    def setUp(self):
        super().setUp();self.arm_fault=None
    def snapshot_target_before_arm(self):
        h=self.h;g=h.g
        with h.engine.connect() as c:
            tables=((g.actions,g.actions.c.action_key==h.buy_ident.action_key),
                (g.attempts,g.attempts.c.attempt_id=="a"),(h.buy.reserved,h.buy.reserved.c.attempt_id=="a"),
                (g.dispatch_journal,g.dispatch_journal.c.attempt_id=="a"),
                (h.buy.cash,(h.buy.cash.c.market=="KR")&(h.buy.cash.c.account==h.account)),
                (g.custody,(g.custody.c.market=="KR")&(g.custody.c.account==h.account)&(g.custody.c.symbol==TARGET)))
            return tuple(tuple(dict(r) for r in c.execute(sa.select(t).where(p)).mappings()) for t,p in tables)
    def evaluate_entry(self,claim):
        self.callback_calls.append(claim)
        if claim.item.event.symbol!=TARGET:return
        self.entry_calls+=1;self.target_claim=claim;self.enter.set()
        try:
            self.assertTrue(self.go.wait(15));h=self.h
            with self.cont.invocation(self.driver,claim) as slot:
                self.first=self.rt.reserve_verified_entry(claim,**(h.buy_args|{"gate":h.w.gate}))
                self.assertEqual("KR_NATIVE_SOURCE_DEBT_UNPROVEN",self.first.status);self.assertIsNotNone(slot.notice)
                self.veto.set();start=monotonic();self.ready=self.cont.wait_once(slot,self.first);self.wait_ms=(monotonic()-start)*1000
                self.resume_status=slot.result;self.assertTrue(self.ready);self.strict_new_quote()
                self.second=self.rt.reserve_verified_entry(claim,**(h.buy_args|{"gate":h.w.gate}))
                self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.second.status)
                before=self.snapshot_target_before_arm();self.assertEqual(("CREATED",None),self.target_state()["attempt"]);self.assertIsNone(self.target_state()["journal"])
                original=lin.projection
                def invalid(capture,**kw):
                    vals=original(capture,**kw);self.assertEqual(lin.VERSION,vals["lineage_version"])
                    self.assertEqual("BUY",kw["side"]);return vals|{"lineage_sha256":"0"*64}
                try:
                    with patch.object(lin,"projection",side_effect=invalid):self.rt.arm_buy(**h.buy_arm)
                except sa.exc.IntegrityError as ex:
                    self.arm_fault=getattr(ex.orig,"pgcode",None);self.assertEqual("23514",self.arm_fault)
                else:self.fail("actual original journal INSERT accepted corrupt typed proof")
                self.assertEqual(before,self.snapshot_target_before_arm())
                self.assertEqual(("CREATED",None),self.target_state()["attempt"]);self.assertIsNone(self.target_state()["journal"])
                self.assertEqual({},self.rt._buy_fence._issued);self.assertEqual([],h.buy_fake.requests)
        except BaseException as ex:self.entry_error=repr(ex);raise
        finally:self.finished.set()
    def test_actual_arm_check_rollback(self):
        self.assertEqual("rollback",CASE);self.exact_unique_target()
        self.assertTrue(self.driver.start());self.assertTrue(self.enter.wait(15))
        self.until(lambda:all(self.source.health()[s]["offered"]==1 and not self.source.health()[s]["active"] for s in NAMES),seconds=20)
        self.set_now(self.open+timedelta(minutes=38,seconds=13));self.healthy_hold();self.fresh_candidate_quote()
        self.advance("paused",6.,after_seconds=15,anchor_seconds=13.05);self.assertTrue(self.source_pause.wait(15))
        try:
            self.fresh_candidate_quote();self.go.set();self.assertTrue(self.veto.wait(15),self.entry_error)
            self.assert_original_claim();s,selected,boundary=self.hard_sibling()
        finally:self.source_release.set()
        self.assertTrue(self.finished.wait(15),self.entry_error);self.assertIsNone(self.entry_error);self.assertEqual("23514",self.arm_fault)
        self.assertEqual(dict(reserved=(2,0,False),attempt=("CREATED",None),journal=None),self.target_state())
        sell=self.settle_sibling(s,selected);self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        for d in sell:self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        self.assertEqual(1,self.h.count(applications));self.assertEqual(2,self.h.count(evidence));self.assertEqual([],self.h.buy_fake.requests)
        self.assertEqual(1,len(self.arm_rows));self.assertEqual([False],self.lineage_checks)
        print("KR_TYPED_LINEAGE_ROLLBACK "+canonical(dict(holds=self.load,actual_original_arm_check_sqlstate=self.arm_fault,
            attempt_created_preserved=True,no_journal=True,no_permit=True,target_fake=0,sibling_fake=1,sibling_gross=940,
            original_cash_reservation_retained=True,source_auth=False,actual_orders=0,production=False)))

from test_reservation_gateway import ReservationGatewayContract
class TypedLineageDDLContract(ReservationGatewayContract):
    def test_legacy_unknown_before_and_after_ddl_and_forged_residual(self):
        h=self;g=self.g;j=g.dispatch_journal
        # Deliberate old structural foreign lexical row, not a fake actual order.
        raw=dict(market="US",account_scope="foreign",symbol="LEGACY",client_key="x\x00y",position_cycle_id="old",
            attempt_id="old-legacy",action_key="1"*64,side="UNKNOWN")
        with self.engine.begin() as c:
            c.execute(j.insert().values(attempt_id="old-legacy",action_key="1"*64,token_digest="2"*64,writer_term=1,
                snapshot_id="snap",status="FAKE_ACK_OBSERVED",kr_native_intent=raw))
        fixture=lin._JournalLineageFixture(g);fixture.install()
        ident=self.identity(owner="PB1",life="newA",action="BUY_ENTRY:ENTRY")
        keys=dict(account=self.account,symbol="005930",client="target",cycle="newA",event="3"*64,attempt="target",action=ident.action_key)
        with self.engine.begin() as c:
            self.assertEqual(1,g._locked(c,g.writer,dict(market="KR",account=self.account),"term")["term"])
            self.assertFalse(old_read(c,j,keys));self.assertTrue(fixture.debt(c,j,**keys))
            # Fresh unversioned malformed legacy insert after DDL stays unknown.
            c.execute(j.insert().values(attempt_id="new-legacy",action_key="4"*64,token_digest="5"*64,writer_term=1,
                snapshot_id="snap",status="POSSIBLE_SEND",kr_native_intent={"extra":"\ud800"}))
            self.assertTrue(fixture.debt(c,j,**keys))
            # Deliberate self-consistent forged typed INSERT: the fixture DDL
            # enforces row consistency and immutability, not writer provenance.
            # No original claim/reservation/arm/ACK/fill or broker authentication.
            outer="forged-typed";client="forged-client"
            from dataclasses import replace
            from trader.compact_core_v4.kr_ack_evidence import KRBuyOrderWitness,freeze_buy_intent
            from datetime import datetime
            time=datetime(2026,12,24,10,0,tzinfo=__import__("zoneinfo").ZoneInfo("Asia/Seoul"))
            other=replace(ident,action="BUY_ENTRY:OTHER")
            proof=KRBuyOrderWitness("portfolio","LIMIT",True).freeze(identity=other,symbol="006000",attempt_id=outer,
                client_key=client,requested_qty=1,price_micros=25_000_000,evidence="6"*64,event_id="7"*64,
                event_digest="8"*64,cash_snapshot_id="cash",custody_snapshot_id="snap",quote_deadline=time+timedelta(seconds=3))
            body=freeze_buy_intent(proof,identity=other,symbol="006000",attempt_id=outer,client_key=client,requested_qty=1,submitted_at=time)
            cap=lin.capture_intent(body);proj=lin.projection(cap,scope=self.scope,identity=other,symbol="006000",attempt=outer,
                client=client,qty=1,writer_term=1,side="BUY")
            self.assertEqual(lin.VERSION,proj["lineage_version"])
            c.execute(j.insert().values(attempt_id=outer,action_key=other.action_key,token_digest="9"*64,writer_term=1,
                snapshot_id="snap",status="POSSIBLE_SEND",kr_native_intent=body,**proj))
            self.assertEqual(0,c.execute(sa.select(sa.func.count()).select_from(g.attempts)).scalar_one())
            self.assertEqual(lin.VERSION,c.execute(sa.select(j.c.lineage_version).where(j.c.attempt_id==outer)).scalar_one())
            self.assertTrue(fixture.debt(c,j,**keys)) # legacy unknown remains sticky
            idx=c.execute(sa.text("SELECT indexname,indexdef FROM pg_indexes WHERE tablename='cc_v4_iso_dispatch' ORDER BY indexname")).all()
            self.assertEqual(7,len(idx));self.assertTrue(any("lineage_unknown" in name for name,_ in idx))
        print("KR_TYPED_LINEAGE_DDL "+canonical(dict(old_legacy_unknown=True,new_legacy_unknown=True,
            old_foreign_lexical_skipped=True,self_consistent_forged_typed_insert_not_auth=True,indexes=[name for name,_ in idx],
            source_auth=False,actual_orders=0,production=False)))
