"""Validation-only common TP1 first target on original isolated SQL and inbox."""
from dataclasses import replace
from datetime import date,datetime,timedelta
from decimal import Decimal
import json
import time
import unittest
from zoneinfo import ZoneInfo

import sqlalchemy as sa
from test_reservation_gateway import ReservationGatewayContract
from tp1_common_target_fixture_registry import FixtureRegistry,FixtureDecision,digest,dump,remainder_example
from trader.compact_core_v4.decision_events import Scope,Lane,EventKind,ClockSource,DecisionEvent,DecisionWorkset
from trader.compact_core_v4.decision_inputs import bind_quote
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings


class CommonFirstTargetFixture(unittest.TestCase):
    def setUp(self):
        ReservationGatewayContract.setUp(self)
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.inbox.metadata.drop_all(self.engine)
        self.inbox.metadata.create_all(self.engine)
        self.registry=FixtureRegistry(self.g,self.inbox,mode="FIXTURE_ONLY_NO_ORDER")
        self.registry.metadata.drop_all(self.engine)
        self.registry.metadata.create_all(self.engine)
        self.symbols={"KR":"005930","US":"MSFT"}
        self.owners={"KR":"PB1","US":"US_STANDARD"}
        self.scopes={m:Scope(m,self.scope.account,self.scope.trading_date,self.scope.epoch) for m in ("KR","US")}
        self.work={}
        self.clock={}
        self.cycles={"KR":"new-kr-cycle","US":"new-us-cycle"}
        with self.engine.begin() as c:
            for m in ("KR","US"):
                c.execute(self.g.custody.insert().values(market=m,account=self.account,symbol=self.symbols[m],
                    snapshot_id="empty",holding=0,orderable=0,uncertain=False))
                c.execute(self.g.binding.insert().values(market=m,account=self.account,epoch=self.scope.epoch,
                    owner=self.owners[m],lifecycle=self.cycles[m],symbol=self.symbols[m]))
        for m in ("KR","US"):
            self._init_lane(m)
        self.assertEqual(0,self.count(self.g.actions))
        self.assertEqual(0,self.count(self.g.reservations))

    def tearDown(self):
        self.registry.metadata.drop_all(self.engine)
        self.inbox.metadata.drop_all(self.engine)
        ReservationGatewayContract.tearDown(self)

    count=ReservationGatewayContract.count

    def _init_lane(self,m):
        scope=self.scopes[m]
        self.work[m]=DecisionWorkset(scope,frozenset({self.symbols[m]}),frozenset(),frozenset())
        self.inbox.initialize_pb1_symbols(self.work[m],capacity_per_symbol=8,term=1)
        self.clock[m]=datetime.combine(scope.trading_date,datetime.min.time(),ZoneInfo("Asia/Seoul" if m=="KR" else "America/New_York")).replace(hour=10)

    def _enroll(self,m,*,mode=None,contract=None,cycle=None):
        mode=mode or ("KR_SELECTIVE" if m=="KR" else "US_SELECTIVE")
        cycle=cycle or self.cycles[m]
        contract=contract or digest({"fixture_candidate":m,"cycle":cycle,"mode":mode})
        status=self.registry.enroll_prospective_fixture(scope=self.scopes[m],symbol=self.symbols[m],cycle=cycle,
            contract_sha=contract,legacy_sha=digest({"fixture_legacy":m}),
            fixture_buy_event_digest=digest({"fixture_only_future_buy":m,"cycle":cycle}),mode=mode,term=1)
        return status,contract

    def _custody(self,m,holding,orderable,*,snapshot="held",uncertain=False):
        # Synthetic fixture state transition ONLY. No assertion of authentic BUY.
        with self.engine.begin() as c:
            c.execute(self.g.custody.update().where(self.g.custody.c.market==m,self.g.custody.c.account==self.account,
                self.g.custody.c.symbol==self.symbols[m]).values(holding=holding,orderable=orderable,snapshot_id=snapshot,uncertain=uncertain,
                    revision=self.g.custody.c.revision+1))

    def _holdings(self,m,holding,orderable,*,cycle=None):
        scope=self.scopes[m];symbol=self.symbols[m]
        return verify_holdings(scope=scope,broker_rows=(BrokerHolding(scope,symbol,holding,orderable),),
            ledger_rows=(OwnershipWitness(scope,symbol,self.owners[m],cycle or self.cycles[m],holding),),
            broker_snapshot_complete=True,ledger_scope_verified=True)

    def _claim(self,m,seq,price,*,source_clock=ClockSource.NATIVE_EXCHANGE):
        self.clock[m]+=timedelta(seconds=1)
        event=DecisionEvent(self.scopes[m],self.symbols[m],EventKind.QUOTE,"common-native-shaped-fixture","g1",
            seq,self.clock[m],self.clock[m],source_clock)
        quote=QuoteSnapshot(event,Decimal(price),Decimal(price),Decimal(price)+1)
        item,=bind_quote(quote,self.work[m])
        self.assertEqual("QUEUED",self.inbox.offer(item))
        claim=self.inbox.claim_next_pb1_symbol(self.scopes[m],term=1)
        self.assertIsNotNone(claim)
        return claim

    def _decision(self,m,contract,price,n,kind="FULL"):
        evidence={"market":m,"fixture_classifier_not_authenticated":True,"classification":kind,"decision_price":str(price)}
        return FixtureDecision(contract,n,Decimal(price),"bid",kind,"fixture-classifier",dump(evidence),digest(evidence))

    def _freeze(self,m,claim,contract,holding,orderable,target,kind="FULL",**kw):
        args=dict(symbol=self.symbols[m],cycle=self.cycles[m],holdings=self._holdings(m,holding,orderable),
                  decision=self._decision(m,contract,claim.item.quote.bid,target,kind),term=1,snapshot_id="held",
                  clock=lambda:self.clock[m],max_quote_age=timedelta(seconds=10))|kw
        return self.registry.freeze(claim,**args)

    def _economic_zero(self):
        for table in (self.g.actions,self.g.attempts,self.g.reservations,self.g.ack_bindings,self.g.receipts,self.g.dispatch_journal,self.g.cancel_proofs):
            self.assertEqual(0,self.count(table),table.name)

    def _restart(self):
        self.engine.dispose()
        self.g=IsolatedReservationGateway(self.engine)
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.registry=FixtureRegistry(self.g,self.inbox,mode="FIXTURE_ONLY_NO_ORDER")

    def _freeze_measured(self,m,*args,**kw):
        stmts=[]
        def count(*v):
            stmts.append(v[2].split()[0].upper())
        sa.event.listen(self.engine,"before_cursor_execute",count)
        begin=time.perf_counter_ns()
        try:result=self._freeze(m,*args,**kw)
        finally:
            elapsed=(time.perf_counter_ns()-begin)/1e6
            sa.event.remove(self.engine,"before_cursor_execute",count)
        return result,{"ms":round(elapsed,4),"SQL":len(stmts),"SELECT":stmts.count("SELECT"),"INSERT":stmts.count("INSERT"),"UPDATE":stmts.count("UPDATE")}

    def _first_then_later(self,m,later_kind,later_n):
        status,contract=self._enroll(m)
        self.assertEqual("FIXTURE_ENROLLED_NO_AUTHORITY",status)
        self._custody(m,10,8)
        first=self._claim(m,1,108)
        result,measured=self._freeze_measured(m,first,contract,10,8,10)
        self.assertEqual("FIRST_TARGET_FROZEN_AUDIT_ONLY",result.status)
        self.assertFalse(result.order_authorized)
        body=json.loads(result.body)
        self.assertEqual((10,8,10,"108",first.identity),(body["holding"],body["orderable"],body["target_qty"],body["decision_price"],body["event_id"]))
        self._economic_zero()
        self.assertTrue(self.inbox.finish(first))  # original advisory end, absolutely not broker stage completion
        self._restart()
        later=self._claim(m,2,111)
        next_result,replay_measured=self._freeze_measured(m,later,contract,10,8,later_n,later_kind)
        self.assertEqual(("FIRST_TARGET_ALREADY_FROZEN_AUDIT_ONLY",result.digest,result.body,False),
            (next_result.status,next_result.digest,next_result.body,next_result.order_authorized))
        self.assertEqual(1,self.count(self.registry.targets))
        same=self.registry.read_audit(scope=self.scopes[m],symbol=self.symbols[m],cycle=self.cycles[m],contract_sha=contract)
        self.assertEqual(("ORIGINAL_TARGET_AUDIT_ONLY",result.digest),(same.status,same.digest))
        self.assertFalse(same.order_authorized)
        different=self._freeze(m,later,digest({"changed_contract":m}),10,8,later_n,later_kind)
        self.assertEqual("FIXTURE_ENROLLMENT_UNPROVEN",different.status)
        self._economic_zero()
        print("COMMON_FIRST_TARGET_FIXTURE",json.dumps({"market":m,"first_bid":108,"first_target":10,
            "orderable":8,"later_bid":111,"later_classification_qty":later_n,"retained_target":10,
            "retained_event":"first","fixture_only":True,"economic_actions":0,"order_authority":False,
            "first_audit":measured,"replay_audit":replay_measured},sort_keys=True))

    def test_kr_first_target_is_immutable(self):
        self._first_then_later("KR","KEEP25",2)

    def test_us_first_target_is_immutable(self):
        self._first_then_later("US","SELECTIVE75",7)

    def test_existing_holding_and_disabled_mode_cannot_enroll(self):
        self._custody("KR",10,10)
        status,contract=self._enroll("KR")
        self.assertEqual("FIXTURE_EXISTING_HOLDING_NO_ENROLLMENT",status)
        claim=self._claim("KR",1,108)
        self.assertEqual("FIXTURE_ENROLLMENT_UNPROVEN",self._freeze("KR",claim,contract,10,10,10).status)
        self.assertEqual(0,self.count(self.registry.enrollments))
        self.assertEqual(0,self.count(self.registry.targets))
        with self.assertRaises(ValueError):FixtureRegistry(self.g,self.inbox,mode="OFF")
        self._economic_zero()

    def test_malformed_stale_or_changed_inputs_do_not_freeze(self):
        status,contract=self._enroll("KR");self.assertEqual("FIXTURE_ENROLLED_NO_AUTHORITY",status)
        self._custody("KR",10,10)
        claim=self._claim("KR",1,108)
        for kwargs,expected in (
            (dict(snapshot_id="stale"),"FIXTURE_CUSTODY_CHANGED"),
            (dict(decision=self._decision("KR",contract,999,10)),"FIXTURE_HOLDING_OR_DECISION_UNPROVEN"),
            (dict(clock=lambda:self.clock["KR"]+timedelta(seconds=11)),"FIXTURE_QUOTE_STALE"),
            (dict(decision=replace(self._decision("KR",contract,108,10),classifier_digest="0"*64)),"FIXTURE_HOLDING_OR_DECISION_UNPROVEN"),
            (dict(holdings=self._holdings("KR",9,9)),"FIXTURE_HOLDING_OR_DECISION_UNPROVEN"),
            ):
            self.assertEqual(expected,self._freeze("KR",claim,contract,10,10,10,**kwargs).status)
        self.assertEqual(0,self.count(self.registry.targets))
        self.assertTrue(self.inbox.finish(claim))
        proxy=self._claim("KR",2,108,source_clock=ClockSource.LOCAL_RECEIPT_PROXY)
        self.assertEqual("FIXTURE_INPUT_UNPROVEN",self._freeze("KR",proxy,contract,10,10,10).status)
        self.assertTrue(self.inbox.finish(proxy))
        self.assertEqual(0,self.count(self.registry.targets));self._economic_zero()

    def test_post_insert_stale_rolls_back_and_replay_exact(self):
        status,contract=self._enroll("US");self.assertEqual("FIXTURE_ENROLLED_NO_AUTHORITY",status)
        self._custody("US",10,10)
        claim=self._claim("US",1,108)
        clocks=[self.clock["US"],self.clock["US"],self.clock["US"]+timedelta(seconds=11)]
        with self.assertRaisesRegex(RuntimeError,"FIXTURE_QUOTE_EXPIRED_BEFORE_COMMIT"):
            self._freeze("US",claim,contract,10,10,10,clock=lambda:clocks.pop(0))
        self.assertEqual(0,self.count(self.registry.targets))
        self.assertEqual("FIRST_TARGET_FROZEN_AUDIT_ONLY",self._freeze("US",claim,contract,10,10,10).status)
        self._economic_zero()

    def test_first_event_lineage_missing_never_returns_success(self):
        status,contract=self._enroll("KR");self.assertEqual("FIXTURE_ENROLLED_NO_AUTHORITY",status)
        self._custody("KR",10,10)
        first=self._claim("KR",1,108)
        self.assertEqual("FIRST_TARGET_FROZEN_AUDIT_ONLY",self._freeze("KR",first,contract,10,10,10).status)
        self.assertTrue(self.inbox.finish(first))
        with self.engine.begin() as c:
            c.execute(self.inbox.events.update().where(self.inbox.events.c.identity==first.identity).values(digest="0"*64))
        late=self._claim("KR",2,111)
        self.assertEqual("FIXTURE_ORIGINAL_TARGET_CORRUPT",self._freeze("KR",late,contract,10,10,2,"KEEP25").status)
        self.assertEqual(1,self.count(self.registry.targets));self._economic_zero()

    def test_cross_epoch_same_cycle_no_second_target_new_cycle_independent(self):
        m="US";status,contract=self._enroll(m);self.assertEqual("FIXTURE_ENROLLED_NO_AUTHORITY",status)
        self._custody(m,10,10)
        first=self._claim(m,1,108)
        target=self._freeze(m,first,contract,10,10,10)
        self.assertEqual("FIRST_TARGET_FROZEN_AUDIT_ONLY",target.status)
        self.assertTrue(self.inbox.finish(first))
        old_scope=self.scopes[m]
        new_scope=Scope(m,old_scope.account,date(2026,12,28),"second-epoch")
        self.scopes[m]=new_scope;self._init_lane(m)
        with self.engine.begin() as c:
            c.execute(self.g.writer.update().where(self.g.writer.c.market==m,self.g.writer.c.account==self.account).values(epoch=new_scope.epoch))
            c.execute(self.g.binding.insert().values(market=m,account=self.account,epoch=new_scope.epoch,
                owner=self.owners[m],lifecycle=self.cycles[m],symbol=self.symbols[m]))
        late=self._claim(m,1,111)
        self.assertEqual(target.digest,self._freeze(m,late,contract,10,10,7,"SELECTIVE75").digest)
        self.assertEqual(1,self.count(self.registry.targets))
        self.assertTrue(self.inbox.finish(late))
        # Synthetic closed old cycle + next prospective empty fixture. No live
        # inventory alteration and no genuine settlement claim.
        self._custody(m,0,0,snapshot="empty-next")
        with self.engine.begin() as c:
            c.execute(self.g.binding.delete().where(self.g.binding.c.market==m,self.g.binding.c.account==self.account,
                self.g.binding.c.epoch==new_scope.epoch,self.g.binding.c.lifecycle==self.cycles[m]))
            self.cycles[m]="next-prospective-cycle"
            c.execute(self.g.binding.insert().values(market=m,account=self.account,epoch=new_scope.epoch,
                owner=self.owners[m],lifecycle=self.cycles[m],symbol=self.symbols[m]))
        status,new_contract=self._enroll(m)
        self.assertEqual("FIXTURE_ENROLLED_NO_AUTHORITY",status)
        self._custody(m,3,3)
        nxt=self._claim(m,2,104)
        r=self._freeze(m,nxt,new_contract,3,3,2,"SELECTIVE75")
        self.assertEqual(("FIRST_TARGET_FROZEN_AUDIT_ONLY",2),(r.status,json.loads(r.body)["target_qty"]))
        self.assertEqual(2,self.count(self.registry.targets));self._economic_zero()

    def test_remainder_is_non_authorizing_and_no_fake_stage_completion(self):
        baseline=dict(target=10,confirmed_stage_fill=4,open_or_uncertain=False,known_terminal=True,holding=6,orderable=6,unreflected_local_reserved=0)
        cases=((dict(open_or_uncertain=True),("WAIT_ORIGINAL_TERMINAL",0,False)),
               (dict(known_terminal=False),("WAIT_ORIGINAL_TERMINAL",0,False)),
               ({},("REMAINDER_AUDIT_ONLY",6,False)),
               (dict(holding=3,orderable=2),("REMAINDER_AUDIT_ONLY",2,False)),
               (dict(unreflected_local_reserved=2),("REMAINDER_AUDIT_ONLY",4,False)),
               (dict(orderable=4,unreflected_local_reserved=0),("REMAINDER_AUDIT_ONLY",4,False)),
               (dict(confirmed_stage_fill=10,holding=0,orderable=0),("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",0,False)),
               (dict(holding=0,orderable=0),("CUSTODY_ZERO_NOT_SYNTHETIC_TP_FILL",0,False)),
               (dict(target=0,confirmed_stage_fill=0,holding=1,orderable=1),("NO_TARGET_NOT_STAGE_COMPLETION",0,False)),
               (dict(confirmed_stage_fill=11),("INPUT_UNPROVEN",0,False)))
        for updates,expected in cases:self.assertEqual(expected,remainder_example(**(baseline|updates)))
        self._economic_zero()


if __name__=="__main__":
    unittest.main(verbosity=2)
