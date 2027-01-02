"""Intermediate selected logical hard target legs with EXACT ORIGINAL
settlement_inbox base0. Actual second native receipt rollback evidence.
No product, operating DDL or real order."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime,timedelta
from dataclasses import replace
from trader.compact_core_v4.kr_ack_evidence import KRSubmitIntent
from decimal import Decimal
from time import monotonic
from unittest.mock import patch
import sqlalchemy as sa
from trader.compact_core_v4.native_kr_hard_target_diagnostic import _KRHardLogicalTargetFixture
from trader.compact_core_v4.preio_fence import IsolatedPreIOFence
from trader.settlement.core import SettlementConflict
from trader.settlement.schema import applications,evidence
from test_kr_hard_stop_residual_0102 import ActualKRHardResidual,CASE,canonical

class ActualHardLogicalTargetIntermediate(ActualKRHardResidual):
    def setUp(self):
        super().setUp();self.fixture=_KRHardLogicalTargetFixture(self.rt);self.fixture.install()
    def marker(self,identity,attempt):
        with self.h.engine.connect() as c:
            target=c.execute(sa.select(self.fixture.targets).where(self.fixture.targets.c.action_key==identity.action_key)).mappings().one()
            leg=c.execute(sa.select(self.fixture.legs).where(self.fixture.legs.c.attempt_id==attempt)).mappings().one()
        return dict(target=dict(target),leg=dict(leg))
    def first(self):
        h=self.h
        with ThreadPoolExecutor(max_workers=1,thread_name_prefix="logical-hard-source") as pool:
            fut,before,active,custody=self.begin_poll(pool,"orderable3");rr=self.end_poll(fut,before)
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",dict(rr.outcomes)[self.target])
        self.assertEqual((10,3,False),tuple(self.custody()[self.target][k] for k in ("holding","orderable","uncertain")))
        proof=self.exact_holdings();self.push_target();old=self.finish_target()
        self.inspect(old,"KR_NATIVE_CUSTODY_CHANGED",qty=0,armed=False);self.assert_pristine(old["attempt"])
        self.bind_current(self.target,proof)
        self.push_target("arm")
        attempt="target-"+CASE+"-"+str(h.wave)
        with h.engine.connect() as db:
            a=db.execute(sa.select(h.g.actions).where(h.g.actions.c.active_attempt_id==attempt)).mappings().one()
            identity=self.make_identity(a)
        m=self.marker(identity,attempt)
        self.assertEqual((10,3,1),(m["target"]["body"]["logical_target"],m["leg"]["body"]["requested"],m["leg"]["ordinal"]))
        st=self.target_state(attempt);self.assertEqual(("IN_FLIGHT",10,0,10,attempt),st["action"])
        self.assertEqual((3,0,False),st["reservation"]);self.assertIsNone(st["journal"])
        # Exact original standalone lower arm is not selected marker authority.
        standalone=IsolatedPreIOFence(h.g,kr_session_gate=self.rt._protection)
        self.assertIsNone(standalone.arm(scope=self.scope,identity=identity,symbol=self.target,
            attempt_id=attempt,writer_term=1,custody_snapshot_id=h.snaps[self.target],verified_fresh_quote=True))
        row=self.rt._linked(self.rt._sell.outcomes,identity,attempt,1);p=row["native_kr_proof"]
        intent=KRSubmitIntent(p["portfolio_epoch"],p["order_type"],h.t.now)
        self.assertIsNone(self.rt._sell_fence.arm(scope=self.scope,identity=identity,symbol=self.target,attempt_id=attempt,
            writer_term=1,custody_snapshot_id=h.snaps[self.target],verified_fresh_quote=True,kr_intent=intent,
            kr_quote_deadline=datetime.fromisoformat(p["quote_deadline"]),kr_expected_custody=(p["holding"],p["orderable"])))
        self.assertEqual(st,self.target_state(attempt))
        # Scratch-only own ACK/APPLIED/provisional app/evidence negatives.
        # Exercise actual rt.arm_sell capability, not missing-ticket shortcut.
        g=h.g;client="client-"+attempt;phys=dict(market="KR",account=h.account,symbol=self.target)
        fields=dict(env="practice",market="KR",account_scope=h.account,trading_epoch_id=self.scope.epoch,
            strategy_owner="PB1",position_cycle_id=identity.lifecycle_id,client_order_key=client,broker_trade_date=self.scope.trading_date,
            exchange="KRX",side="SELL",currency="KRW")
        cases=((g.ack_bindings,g.ack_bindings.c.attempt_id,attempt,dict(phys,attempt_id=attempt,side="SELL",trade_date=self.scope.trading_date,exchange="KRX",broker_order_no="0000000998",client_key=client,proof_digest="f"*64)),
            (g.receipts,g.receipts.c.digest,"e"*64,dict(phys,attempt_id=attempt,digest="e"*64,body={},state="APPLIED")),
            (applications,applications.c.settlement_key,"scratch-app",dict(fields,settlement_key="scratch-app",requested_qty=3)),
            (evidence,evidence.c.evidence_id,"scratch-evidence",dict(fields,evidence_id="scratch-evidence",settlement_key="scratch-app",evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL",evidence_digest="d"*64,confirmed_cumulative_qty=0)))
        for tab,col,key,values in cases:
            with h.engine.begin() as db:self.assertEqual(1,db.execute(tab.insert().values(**values)).rowcount)
            try:
                self.assertIsNone(self.rt.arm_sell(identity=identity,symbol=self.target,attempt_id=attempt,writer_term=1,
                    custody_snapshot_id=h.snaps[self.target],verified_fresh_quote=True))
                self.assertIsNone(self.target_state(attempt)["journal"])
            finally:
                with h.engine.begin() as db:self.assertEqual(1,db.execute(tab.delete().where(col==key)).rowcount)
            self.assertEqual(st,self.target_state(attempt))
        self.gate.set();first=self.finish_target()
        self.inspect(first,"LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",qty=3,armed=True,dispatch="FAKE_ACK_LOST")
        self.assertEqual(m,self.marker(identity,attempt));self.assertEqual("SELL:HARD_STOP:FULL_EXIT",first["out"].identity.action)
        self.assertEqual(identity,first["out"].identity)
        chosen=dict(symbol=self.target,out=first["out"],attempt=attempt,client=first["client"],qty=3)
        return chosen,m
    @staticmethod
    def make_identity(row):
        from trader.execution_state import SemanticActionIdentity
        return SemanticActionIdentity(row["env"],row["account_id"],row["market"],row["trading_epoch_id"],
            row["strategy_owner"],row["lifecycle_id"],row["action"],row["trade_date"],row["action_instance"])
    def next_target(self,first):
        h=self.h;old=first["attempt"];st=self.target_state(old)
        self.assertEqual(("PARTIALLY_SATISFIED",10,3,7,None),st["action"])
        self.assertEqual((3,3,True),st["reservation"]);self.assertEqual(("FILLED",3,True),st["attempt"]);self.assertEqual(2,st["receipts"])
        local=self.custody()[self.target];self.assertEqual((7,True),(local["holding"],local["uncertain"]))
        self.set_now(h.t.now+timedelta(seconds=1))
        with ThreadPoolExecutor(max_workers=1,thread_name_prefix="logical-residual-source") as pool:
            fut,before,active,_=self.begin_poll(pool,"residual7");rr=self.end_poll(fut,before)
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",dict(rr.outcomes)[self.target])
        self.assertEqual((7,7,False),tuple(self.custody()[self.target][k] for k in ("holding","orderable","uncertain")))
        proof=self.exact_residual_holdings();self.bind_current(self.target,proof);self.bind_current(self.sibling,proof)
        ident=first["out"].identity
        # Common selected acquire and lower generic reserve cannot invent a
        # retry by providing fresh_validation or an ordinary custody flag.
        direct=h.g.claims.acquire(ident,attempt_id="forged-direct",requested_qty=7,client_order_key="forged-direct",fresh_validation=True)
        self.assertFalse(direct.acquired);self.assertEqual("KR_HARD_TARGET_PROOF_UNPROVEN",direct.reason)
        same_key=replace(ident,env="PRACTICE",market="kr",account_id=" "+ident.account_id+" ",strategy_owner="pb1",action=" sell:hard_stop:full_exit ")
        self.assertEqual(ident.action_key,same_key.action_key)
        for alias in (replace(ident,action_instance="foreign-hard"),replace(ident,action="SELL:EXIT_HARD_STOP:FULL_EXIT"),same_key):
            direct=h.g.claims.acquire(alias,attempt_id="forged-hard-alias",requested_qty=7,client_order_key="forged-hard-alias",fresh_validation=True)
            self.assertFalse(direct.acquired);self.assertEqual("KR_HARD_TARGET_PROOF_UNPROVEN",direct.reason)
        with h.engine.begin() as db:
            direct=h.g.claims.acquire(same_key,attempt_id="forged-same-key-conn",requested_qty=7,client_order_key="forged-same-key-conn",fresh_validation=True,_conn=db)
            self.assertFalse(direct.acquired);self.assertEqual("KR_HARD_TARGET_PROOF_UNPROVEN",direct.reason)
        lower=h.g.reserve_sell(scope=self.scope,identity=ident,symbol=self.target,attempt_id="forged-reserve",client_order_key="forged-reserve",
            qty=7,writer_term=1,custody_snapshot_id=h.snaps[self.target],verified_fresh_custody=True)
        self.assertEqual("KR_HARD_TARGET_PROOF_UNPROVEN",lower.status);self.assertEqual(st,self.target_state(old))
        # Existing marker DML cannot rewrite logical target or leg. Triggers
        # are only on private new disposable tables, not operating tables.
        with h.engine.begin() as db:
            for stmt in (self.fixture.targets.update().where(self.fixture.targets.c.action_key==ident.action_key).values(digest="f"*64),
                         self.fixture.legs.delete().where(self.fixture.legs.c.attempt_id==old)):
                try:
                    with db.begin_nested():db.execute(stmt)
                except sa.exc.IntegrityError as e:self.assertEqual("23514",e.orig.pgcode)
                else:self.fail("selected immutable hard target mutation accepted")
        self.push_target("arm");attempt="target-"+CASE+"-"+str(h.wave)
        marker=self.marker(ident,attempt)
        self.assertEqual((10,7,2),(marker["target"]["body"]["logical_target"],marker["leg"]["body"]["requested"],marker["leg"]["ordinal"]))
        self.assertRegex(marker["leg"]["body"]["prior_digest"],"^[0-9a-f]{64}$")
        created=self.target_state(attempt);self.assertEqual(("IN_FLIGHT",10,None,None,attempt),created["action"])
        self.assertEqual((7,0,False),created["reservation"]);self.assertIsNone(created["journal"])
        self.assertEqual("KR_HARD_TARGET_LOCAL_RETRY_UNSUPPORTED",self.rt.retire_unarmed_pretrade_no_send(identity=ident,
            symbol=self.target,attempt_id=attempt,client_key="client-"+attempt))
        self.assertEqual(created,self.target_state(attempt));self.gate.set();second=self.finish_target()
        self.inspect(second,"LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",qty=7,armed=True,dispatch="FAKE_ACK_LOST")
        self.assertEqual(ident,second["out"].identity)
        alive=self.target_state(attempt);self.assertEqual(("UNCERTAIN",10,None,None,attempt),alive["action"])
        self.assertEqual(("UNRESOLVED",None,False),alive["attempt"]);self.assertEqual("FAKE_ACK_LOST",alive["journal"])
        return dict(symbol=self.target,out=second["out"],attempt=attempt,client=second["client"],qty=7),marker
    def historical_receipt(self,selected,broker,qty):
        h=self.h;out=selected["out"];attempt=selected["attempt"];symbol=selected["symbol"]
        with h.engine.connect() as db:j=db.execute(sa.select(h.g.dispatch_journal).where(h.g.dispatch_journal.c.attempt_id==attempt)).mappings().one()
        book=h.native_book(symbol,broker,selected["qty"],qty,qty*94,94,submit_time=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"]))
        return self.rt.receipts.receive_sell(identity=out.identity,symbol=symbol,attempt_id=attempt,
            client_key=selected["client"],broker_order_no=broker,book=book)
    def economic_snapshot(self):
        h=self.h
        with h.engine.connect() as db:
            out={}
            for table in (h.g.actions,h.g.attempts,h.g.reservations,h.g.custody,h.buy.cash,applications,evidence):
                out[table.name]=sorted([dict(x) for x in db.execute(sa.select(table)).mappings()],key=str)
            return out
    def test_intermediate_original_base_rollback(self):
        h=self.h;started=monotonic();self.assertEqual("lower_orderable",CASE);self.initial()
        first,first_marker=self.first()
        self.settle(first,"0000000701")
        first_st=self.target_state(first["attempt"])
        self.assertEqual(("PARTIALLY_SATISFIED",10,3,7,None),first_st["action"])
        second,second_marker=self.next_target(first)
        sibling=self.sibling_send()
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        # Historical actual native ACK after prior owner stopped, no current
        # native quote or source-current authorization re-required.
        self.assertEqual(second["client"],h.ack(second["out"].identity,self.target,second["attempt"],"0000000702"))
        self.assertEqual(sibling["client"],h.ack(sibling["out"].identity,self.sibling,sibling["attempt"],"0000000703"))
        failures=[]
        for qty in (4,7):
            d=self.historical_receipt(second,"0000000702",qty)
            before=self.economic_snapshot()
            try:self.rt.receipts.drain_sell(d)
            except SettlementConflict as exc:self.assertEqual("ISOLATED_NATIVE_CLAIM_DELTA_CONFLICT",str(exc));failures.append(qty)
            else:self.fail("original base0 unexpectedly settled logical second attempt")
            self.assertEqual(before,self.economic_snapshot())
            with h.engine.connect() as db:self.assertEqual("PENDING",db.execute(sa.select(h.g.receipts.c.state).where(h.g.receipts.c.digest==d)).scalar_one())
        # Unaffected actual full-orderable sibling remains independently valid.
        for q in (4,10):
            d=self.historical_receipt(sibling,"0000000703",q)
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d));self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        with h.engine.connect() as db:
            target=db.execute(sa.select(h.g.custody).where(h.g.custody.c.account==h.account,h.g.custody.c.market=="KR",h.g.custody.c.symbol==self.target)).mappings().one()
            self.assertEqual(7,target["holding"])
            self.assertCountEqual([("SELL",3,Decimal(282)),("SELL",10,Decimal(940))],db.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all())
        st=self.target_state(second["attempt"])
        self.assertEqual((7,0,False),st["reservation"]);self.assertEqual("ACKED",st["attempt"][0])
        self.assertIsNone(st["attempt"][1]);self.assertEqual(2,st["receipts"])
        self.assertEqual(("IN_FLIGHT",10,None,None,second["attempt"]),st["action"])
        self.assertEqual([4,7],failures);self.assertEqual(2,h.count(applications));self.assertEqual(4,h.count(evidence));self.assertEqual(6,h.count(h.g.receipts))
        self.assertEqual([first["attempt"],second["attempt"]],self.target_fake.requests);self.assertEqual(1,len(h.fake.requests))
        print("KR_HARD_LOGICAL_BASE0 "+canonical(dict(holds=self.load,candidates=len(self.source.health()),
            first_target=first_st["action"],second_action=st["action"],second_receipt_pending=2,original_base0_rollback=failures,
            first_leg_qty=3,second_leg_qty=7,residual_holding=7,sibling_fake=1,first_terminal=True,partial_full_original_rollback=True,
            native_minute_gets=len(self.http),first_marker_target=first_marker["target"]["body"]["logical_target"],
            second_marker_ordinal=second_marker["leg"]["ordinal"],whole_ms=(monotonic()-started)*1000,
            actual_orders=0,source_auth=False,production=False)))
