from concurrent.futures import ThreadPoolExecutor
import unittest
import sqlalchemy as sa

import test_settlement_inbox as fixturemod
from trader.compact_core_v4.local_no_send import IsolatedLocalNoSend
from trader.compact_core_v4.preio_fence import IsolatedPreIOFence,FakeTransport
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
from trader.settlement.schema import metadata,applications,evidence


class LocalNoSendContract(unittest.TestCase):
    setUp=fixturemod.SettlementInboxContract.setUp
    tearDown=fixturemod.SettlementInboxContract.tearDown
    identity=fixturemod.SettlementInboxContract.identity
    reserve=fixturemod.SettlementInboxContract.reserve
    count=fixturemod.SettlementInboxContract.count

    def make(self):
        metadata.drop_all(self.engine);metadata.create_all(self.engine)
        self.symbol="000001";self.ident=self.identity(life="original-cycle",action="SELL:STOP")
        with self.engine.begin() as c:
            c.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol=self.symbol,snapshot_id="snap",holding=9,orderable=9,uncertain=False))
            for cycle in ("original-cycle","new-cycle"):
                c.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch="epoch",owner="PB1",lifecycle=cycle,symbol=self.symbol))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("a",ident=self.ident,symbol=self.symbol,qty=9))
        self.no=IsolatedLocalNoSend(self.g);self.fence=IsolatedPreIOFence(self.g)
        self.inbox=IsolatedSettlementInbox(self.g)

    def deny(self,**kw):
        return self.no.deny_pretrade(**(dict(scope=self.scope,identity=self.ident,symbol=self.symbol,
                        attempt_id="a",client_key="key-a",writer_term=1)|kw))

    def arm(self):
        return self.fence.arm(scope=self.scope,identity=self.ident,symbol=self.symbol,attempt_id="a",
                        writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)

    def retry(self,fresh=True,**kw):
        return self.no.reserve_after_denial(**(dict(prior_attempt_id="a",verified_fresh_decision=fresh,scope=self.scope,
                identity=self.ident,symbol=self.symbol,attempt_id="b",client_order_key="key-b",qty=9,writer_term=1,
                custody_snapshot_id="snap",verified_fresh_custody=True)|kw)).status

    def rows(self):
        with self.engine.connect() as c:
            r=c.execute(sa.select(self.g.reservations).where(self.g.reservations.c.attempt_id=="a")).mappings().one()
            t=c.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id=="a")).mappings().one()
            a=c.execute(sa.select(self.g.actions).where(self.g.actions.c.action_key==self.ident.action_key)).mappings().one()
            custody=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol==self.symbol)).mappings().one()
            return r,t,a,custody

    def test_created_denial_atomic_no_send_and_same_cycle_fresh_redecision(self):
        self.make();before=self.rows()[3]
        self.assertEqual("LOCAL_NO_SEND_RECORDED_NO_DISPATCH",self.deny())
        r,t,a,c=self.rows()
        self.assertTrue(r["terminal"]);self.assertEqual(0,r["filled"])
        self.assertEqual("ABANDONED_PRE_SUBMIT",t["attempt_state"]);self.assertIsNone(a["active_attempt_id"])
        self.assertEqual("OPEN",a["action_state"]);self.assertEqual(before,c)
        self.assertEqual(0,self.count(self.g.ack_bindings));self.assertEqual(0,self.count(applications))
        self.assertEqual("LOCAL_NO_SEND_ALREADY_RECORDED",self.deny());self.assertIsNone(self.arm())
        self.assertEqual("FRESH_DECISION_REQUIRED",self.retry(fresh=False))
        self.assertEqual("SEMANTIC_CLAIM_BLOCKED",self.reserve("unapproved",ident=self.ident,symbol=self.symbol,qty=9))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.retry())
        self.assertEqual(2,self.count(self.g.reservations));self.assertEqual(1,self.count(self.g.local_no_send))
        self.assertEqual("LOCAL_NO_SEND_ALREADY_RECORDED",self.deny()) # does not release the new attempt
        self.assertEqual("INSUFFICIENT_UNRESERVED_CUSTODY",self.reserve("new",ident=self.identity(life="new-cycle"),symbol=self.symbol,qty=9))
        self.assertEqual(9,self.rows()[3]["holding"])

    def test_prior_cycle_denial_does_not_block_new_cycle(self):
        self.make();new=self.identity(life="new-cycle")
        self.assertEqual("INSUFFICIENT_UNRESERVED_CUSTODY",self.reserve("new",ident=new,symbol=self.symbol,qty=9))
        self.assertEqual("LOCAL_NO_SEND_RECORDED_NO_DISPATCH",self.deny())
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("new",ident=new,symbol=self.symbol,qty=9))
        self.assertEqual("LOCAL_NO_SEND_ALREADY_RECORDED",self.deny())
        self.assertEqual(9,self.rows()[3]["holding"])

    def test_possible_send_never_becomes_no_send_even_before_transport(self):
        self.make();permit=self.arm();self.assertIsNotNone(permit)
        self.assertEqual("LOCAL_NO_SEND_EXTERNAL_EVIDENCE_PRESENT",self.deny())
        self.assertEqual(0,self.count(self.g.local_no_send));self.assertFalse(self.rows()[0]["terminal"])
        self.assertEqual("UNRESOLVED",self.rows()[1]["attempt_state"])
        self.assertEqual("INSUFFICIENT_UNRESERVED_CUSTODY",self.reserve("new",ident=self.identity(life="new-cycle"),symbol=self.symbol,qty=9))
        self.assertEqual("FAKE_ACK_LOST",self.fence.dispatch_fake(permit,FakeTransport("lost_ack"),verified_fresh_quote=True))
        self.assertEqual("LOCAL_NO_SEND_EXTERNAL_EVIDENCE_PRESENT",self.deny())

    def test_wrong_identity_reason_and_old_writer_fail_closed(self):
        self.make()
        for change in (dict(client_key="wrong"),dict(identity=self.identity(life="new-cycle")),dict(reason="EXPIRED"),dict(writer_term=2)):
            self.assertNotIn(self.deny(**change),("LOCAL_NO_SEND_RECORDED_NO_DISPATCH","LOCAL_NO_SEND_ALREADY_RECORDED"))
        self.assertEqual(0,self.count(self.g.local_no_send));self.assertFalse(self.rows()[0]["terminal"])

    def test_unrelated_custody_uncertainty_not_cleared(self):
        self.make()
        with self.engine.begin() as c:
            c.execute(self.g.custody.update().where(self.g.custody.c.market=="KR",self.g.custody.c.symbol==self.symbol).values(uncertain=True,uncertain_reason="UNRELATED_CONFLICT"))
        self.assertEqual("LOCAL_NO_SEND_RECORDED_NO_DISPATCH",self.deny())
        self.assertTrue(self.rows()[3]["uncertain"]);self.assertEqual("UNRELATED_CONFLICT",self.rows()[3]["uncertain_reason"])
        self.assertEqual("CUSTODY_UNPROVEN",self.retry())

    def test_late_ack_contradiction_fences_not_resurrects(self):
        self.make();self.assertEqual("LOCAL_NO_SEND_RECORDED_NO_DISPATCH",self.deny())
        self.assertEqual("LOCAL_NO_SEND_ACK_CONFLICT_FENCED",self.inbox.bind_ack(identity=self.ident,symbol=self.symbol,attempt_id="a",
                client_key="key-a",broker_order_no="synthetic-conflict",exchange="KRX",proof_digest="conflict",authoritative_ack=True))
        self.assertEqual(0,self.count(self.g.ack_bindings));self.assertEqual("ABANDONED_PRE_SUBMIT",self.rows()[1]["attempt_state"])
        self.assertEqual("LOCAL_NO_SEND_ACK_CONFLICT",self.rows()[3]["uncertain_reason"])
        self.assertEqual("CUSTODY_UNPROVEN",self.retry())

    def test_atomic_rollback_and_retry(self):
        self.make()
        def fail(conn,cursor,statement,params,context,executemany):
            if statement.startswith("INSERT INTO cc_v4_iso_local_no_send"):raise RuntimeError("injected no-send proof write")
        sa.event.listen(self.engine,"before_cursor_execute",fail)
        try:
            with self.assertRaisesRegex(RuntimeError,"injected"):self.deny()
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail)
        r,t,a,_=self.rows()
        self.assertFalse(r["terminal"]);self.assertEqual("CREATED",t["attempt_state"]);self.assertEqual("a",a["active_attempt_id"])
        self.assertEqual(0,self.count(self.g.local_no_send))
        self.assertEqual("LOCAL_NO_SEND_RECORDED_NO_DISPATCH",self.deny())

    def test_concurrent_arm_vs_deny_only_one_wins(self):
        self.make()
        with ThreadPoolExecutor(max_workers=2) as pool:
            a=pool.submit(self.arm);b=pool.submit(self.deny);permit=a.result();outcome=b.result()
        if permit is None:
            self.assertEqual("LOCAL_NO_SEND_RECORDED_NO_DISPATCH",outcome);self.assertEqual(1,self.count(self.g.local_no_send))
            self.assertEqual(0,self.count(self.g.dispatch_journal))
        else:
            self.assertEqual("LOCAL_NO_SEND_EXTERNAL_EVIDENCE_PRESENT",outcome)
            self.assertEqual(0,self.count(self.g.local_no_send));self.assertEqual(1,self.count(self.g.dispatch_journal))
        self.assertEqual(9,self.rows()[3]["holding"])

    def test_old_denial_proof_cannot_authorize_a_later_attempt(self):
        self.make()
        self.assertEqual("LOCAL_NO_SEND_RETRY_UNPROVEN",self.retry(prior_attempt_id=None))
        self.assertEqual("LOCAL_NO_SEND_RECORDED_NO_DISPATCH",self.deny())
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.retry())
        self.assertEqual("LOCAL_NO_SEND_RECORDED_NO_DISPATCH",self.deny(attempt_id="b",client_key="key-b"))
        self.assertEqual("LOCAL_NO_SEND_RETRY_UNPROVEN",self.retry(attempt_id="c",client_order_key="key-c"))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.retry(prior_attempt_id="b",attempt_id="c",client_order_key="key-c"))

    def economic_conflict(self, table, account=None):
        common=dict(env="practice",market="KR",account_scope=account or self.account,
            trading_epoch_id="previous-epoch",strategy_owner="PB1",position_cycle_id="previous-cycle",
            client_order_key="key-a",broker_trade_date=self.scope.trading_date,
            exchange="KRX",side="SELL",currency="KRW",settlement_key="conflict")
        if table is evidence:
            common.update(evidence_id="contradiction",broker_order_no="native-fixture",
                evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL",evidence_digest="original",
                confirmed_cumulative_qty=1)
        else:
            common.update(requested_qty=9,applied_qty=1)
        with self.engine.begin() as c:c.execute(table.insert().values(**common))

    def test_standalone_evidence_blocks_retirement(self):
        self.make();self.economic_conflict(evidence)
        self.assertEqual("LOCAL_NO_SEND_EXTERNAL_EVIDENCE_PRESENT",self.deny())
        self.assertFalse(self.rows()[0]["terminal"]);self.assertEqual(0,self.count(self.g.local_no_send))

    def test_economic_application_blocks_retirement(self):
        self.make();self.economic_conflict(applications)
        self.assertEqual("LOCAL_NO_SEND_EXTERNAL_EVIDENCE_PRESENT",self.deny())
        self.assertFalse(self.rows()[0]["terminal"]);self.assertEqual(0,self.count(self.g.local_no_send))

    def test_later_economic_evidence_blocks_fresh_redecision(self):
        self.make();self.assertEqual("LOCAL_NO_SEND_RECORDED_NO_DISPATCH",self.deny())
        self.economic_conflict(evidence)
        self.assertEqual("LOCAL_NO_SEND_RETRY_UNPROVEN",self.retry())
        self.assertEqual(1,self.count(self.g.reservations))

    def test_foreign_account_evidence_does_not_block(self):
        self.make();self.economic_conflict(evidence,account="foreign")
        self.assertEqual("LOCAL_NO_SEND_RECORDED_NO_DISPATCH",self.deny())
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.retry())

    def test_missing_economic_schema_does_not_prove_no_send(self):
        self.make();evidence.drop(self.engine)
        self.assertEqual("LOCAL_NO_SEND_ECONOMIC_SCHEMA_UNPROVEN",self.deny())
        self.assertFalse(self.rows()[0]["terminal"])

    def test_duplicate_client_key_same_account_blocks(self):
        self.make()
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("other",ident=self.identity(life="life3"),symbol="B"))
        with self.engine.begin() as c:
            c.execute(self.g.attempts.update().where(self.g.attempts.c.attempt_id=="other").values(client_order_key="key-a"))
        self.assertEqual("LOCAL_NO_SEND_CLIENT_KEY_CONFLICT",self.deny())
        self.assertEqual(0,self.count(self.g.local_no_send))
