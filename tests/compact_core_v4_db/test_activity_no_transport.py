"""Retired no-transport attempts are not dispatched sells (fake broker only)."""
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.order_activity_review import inspect_attempt_activity
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
from trader.settlement.schema import applications, evidence
import test_balance_denial_rearm as fixture
import test_local_no_send_close as legacy


class KRNoTransportActivity(unittest.TestCase):
    setUp=fixture.KRBalanceDenialRearm.setUp
    tearDown=fixture.KRBalanceDenialRearm.tearDown
    connect=fixture.KRBalanceDenialRearm.connect
    restart=fixture.KRBalanceDenialRearm.restart
    count=fixture.KRBalanceDenialRearm.count
    position=fixture.KRBalanceDenialRearm.position
    contract=fixture.KRBalanceDenialRearm.contract
    claim=fixture.KRBalanceDenialRearm.claim
    reserve=fixture.KRBalanceDenialRearm.reserve
    refresh=fixture.KRBalanceDenialRearm.refresh
    retire=fixture.KRBalanceDenialRearm.retire
    rearm=fixture.KRBalanceDenialRearm.rearm

    def report(self,ids=("old",)):
        return inspect_attempt_activity(self.g,self.buy,scope=self.scope,attempt_ids=ids)

    def test_consumed_permit_is_not_dispatched_after_restart(self):
        self.retire()
        calls=[]
        def track(c,cu,s,p,ctx,m):calls.append(s.strip().upper())
        sa.event.listen(self.engine,"before_cursor_execute",track)
        try:
            r=self.report()
            self.assertEqual(("RESERVED_ONLY",0,1,0,0,0,1),
                (r.state,r.unknown,r.sell.reserved,r.sell.possible_dispatch,
                 r.sell.acknowledged,r.sell.filled_qty,r.sell.locally_proven_no_transport))
        finally:sa.event.remove(self.engine,"before_cursor_execute",track)
        self.assertFalse(any(s.startswith(("UPDATE","INSERT","DELETE")) for s in calls))
        self.assertEqual(2,sum(s.startswith("SELECT") and "UNION ALL" in s for s in calls))
        out=self.rearm()
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        self.restart()
        r=self.report(("old","new"))
        self.assertEqual(("RESERVED_ONLY",0,2,0,1),
            (r.state,r.unknown,r.sell.reserved,r.sell.possible_dispatch,r.sell.locally_proven_no_transport))

    def test_malformed_proof_or_pending_receipt_is_not_a_no_send(self):
        self.retire()
        for col,bad,good in (("writer_term",2,1),("requested",9,10),("broker_submit",True,False)):
            with self.engine.begin() as db:db.execute(self.g.local_no_send.update().values({col:bad}))
            r=self.report()
            self.assertEqual(("REVIEW_REQUIRED",1,1,0),
                (r.state,r.unknown,r.sell.possible_dispatch,r.sell.locally_proven_no_transport))
            with self.engine.begin() as db:db.execute(self.g.local_no_send.update().values({col:good}))
        with self.engine.begin() as db:db.execute(self.g.receipts.insert().values(
            digest="d"*64,market="KR",account=self.account,symbol="005930",attempt_id="old",body={},state="APPLIED"))
        self.assertEqual(("REVIEW_REQUIRED",1),(self.report().state,self.report().unknown))

    def test_late_ack_conflict_retains_uncertainty(self):
        self.retire()
        self.assertEqual("LOCAL_NO_SEND_ACK_CONFLICT_FENCED",IsolatedSettlementInbox(self.g).bind_ack(
            identity=self.old.identity,symbol="005930",attempt_id="old",client_key="client-old",
            broker_order_no="late-fixture",exchange="KRX",proof_digest="fixture",authoritative_ack=True))
        self.restart()
        r=self.report()
        self.assertEqual(("REVIEW_REQUIRED",1,1,0),
            (r.state,r.unknown,r.sell.possible_dispatch,r.sell.locally_proven_no_transport))

    def test_same_client_economic_row_even_prior_epoch_blocks_local_proof(self):
        self.retire()
        # A contradictory economic application must not be ignored merely
        # because it was attributed to another cycle/epoch. Foreign account
        # records, on the other hand, are not evidence about this attempt.
        values=dict(settlement_key="fixture",env="practice",market="KR",account_scope="foreign",
            trading_epoch_id="old",strategy_owner="PB1",position_cycle_id="old-cycle",
            client_order_key="client-old",requested_qty=10,broker_trade_date=self.scope.trading_date,
            exchange="KRX",side="SELL",currency="KRW",applied_qty=1)
        with self.engine.begin() as db:db.execute(applications.insert().values(**values))
        self.assertEqual(1,self.report().sell.locally_proven_no_transport)
        with self.engine.begin() as db:db.execute(applications.update().values(account_scope=self.account))
        r=self.report()
        self.assertEqual(("REVIEW_REQUIRED",1,1,0),
            (r.state,r.unknown,r.sell.possible_dispatch,r.sell.locally_proven_no_transport))

    def test_missing_economic_schema_does_not_prove_absence(self):
        self.retire()
        evidence.drop(self.engine)
        r=self.report()
        self.assertEqual(("REVIEW_REQUIRED",1,1,0),
            (r.state,r.unknown,r.sell.possible_dispatch,r.sell.locally_proven_no_transport))


class USNoTransportActivity(unittest.TestCase):
    setUp=fixture.USBalanceDenialRearm.setUp
    tearDown=fixture.USBalanceDenialRearm.tearDown
    start=fixture.USBalanceDenialRearm.start
    reopen=fixture.USBalanceDenialRearm.reopen
    count=fixture.USBalanceDenialRearm.count
    refresh=fixture.USBalanceDenialRearm.refresh
    retire=fixture.USBalanceDenialRearm.retire
    put_hard=fixture.USBalanceDenialRearm.put_hard

    def test_us_proven_no_transport_and_corrupt_journal(self):
        self.retire()
        def report():return inspect_attempt_activity(self.g,self.buy,scope=self.us,attempt_ids=("hard",))
        r=report()
        self.assertEqual(("RESERVED_ONLY",0,0,1),
            (r.state,r.unknown,r.sell.possible_dispatch,r.sell.locally_proven_no_transport))
        with self.engine.begin() as db:db.execute(self.g.dispatch_journal.update().values(status="POSSIBLE_SEND"))
        r=report()
        self.assertEqual(("REVIEW_REQUIRED",1,1,0),
            (r.state,r.unknown,r.sell.possible_dispatch,r.sell.locally_proven_no_transport))


class LegacyNoTransportActivity(unittest.TestCase):
    setUp=legacy.LocalNoSendClose.setUp
    tearDown=legacy.LocalNoSendClose.tearDown
    identity=legacy.LocalNoSendClose.identity
    reserve=legacy.LocalNoSendClose.reserve
    count=legacy.LocalNoSendClose.count
    make=legacy.LocalNoSendClose.make
    deny=legacy.LocalNoSendClose.deny
    prepare=legacy.LocalNoSendClose.prepare

    def test_unarmed_legacy_denial_keeps_no_send_proof(self):
        self.prepare()
        def report():return inspect_attempt_activity(self.g,self.buy,scope=self.scope,attempt_ids=("a",))
        r=report()
        self.assertEqual(("RESERVED_ONLY",0,0,1),
            (r.state,r.unknown,r.sell.possible_dispatch,r.sell.locally_proven_no_transport))
        with self.engine.begin() as db:db.execute(self.g.local_no_send.update().values(order_http_attempted=True))
        r=report()
        self.assertEqual(("REVIEW_REQUIRED",1,0,0),
            (r.state,r.unknown,r.sell.possible_dispatch,r.sell.locally_proven_no_transport))
