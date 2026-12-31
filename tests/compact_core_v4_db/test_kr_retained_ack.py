from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo
import unittest
import sqlalchemy as sa

import test_settlement_inbox as fixturemod
from trader.compact_core_v4.preio_fence import IsolatedPreIOFence,FakeTransport
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
from trader.compact_core_v4.kr_ack_evidence import KRSubmitIntent,RetainedKRAck,KRHistoricalAckBundle,amendment_history_digest
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest,receive_native_kr_sell
from trader.settlement.core import SettlementConflict
from trader.settlement.schema import metadata,applications


class RetainedKRAckContract(unittest.TestCase):
    setUp=fixturemod.SettlementInboxContract.setUp
    tearDown=fixturemod.SettlementInboxContract.tearDown
    identity=fixturemod.SettlementInboxContract.identity
    reserve=fixturemod.SettlementInboxContract.reserve
    count=fixturemod.SettlementInboxContract.count

    def make(self,send=True):
        metadata.drop_all(self.engine);metadata.create_all(self.engine)
        self.symbol="000001";self.odno="0000000321";self.ident=self.identity(life="original-cycle",action="SELL:STOP_PARTIAL")
        self.submitted=datetime(2026,12,24,9,33,21,123000,tzinfo=ZoneInfo("Asia/Seoul"))
        self.received=self.submitted+timedelta(seconds=1)
        with self.engine.begin() as c:
            c.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol=self.symbol,snapshot_id="snap",holding=107,orderable=107,uncertain=False))
            c.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch="epoch",owner="PB1",lifecycle="original-cycle",symbol=self.symbol))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("a",ident=self.ident,symbol=self.symbol,qty=53))
        self.fence=IsolatedPreIOFence(self.g)
        self.permit=self.fence.arm(scope=self.scope,identity=self.ident,symbol=self.symbol,attempt_id="a",writer_term=1,custody_snapshot_id="snap",
                    verified_fresh_quote=True,kr_intent=KRSubmitIntent("portfolio-original","MARKET",self.submitted))
        self.assertIsNotNone(self.permit)
        self.transport=FakeTransport("lost_ack")
        if send:self.assertEqual("FAKE_ACK_LOST",self.fence.dispatch_fake(self.permit,self.transport,verified_fresh_quote=True))
        with self.engine.connect() as c:j=c.execute(sa.select(self.g.dispatch_journal)).mappings().one()
        self.ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],self.received,
                             {"rt_cd":"0","output":{"ODNO":self.odno}})
        # Synthetic HMM-sized request and holding, not actual HMM source evidence.
        self.raw={"pdno":self.symbol,"sll_buy_dvsn_cd":"01","ord_dvsn_cd":"01","ord_qty":"53","tot_ccld_qty":"53",
            "tot_ccld_amt":"1272053","avg_prvs":"24001","odno":self.odno,"ord_dt":"20261224","ord_tmd":"093321",
            "market":"J","rmn_qty":"0","cncl_cfrm_qty":"0","rjct_qty":"0"}
        self.book=NativeKRSellBook(self.account,"epoch",self.scope.trading_date,"kis_authenticated_order_book",True,True,
                    "original-date-query",2,(self.raw,),raw_rows_digest((self.raw,)))
        self.bundle=KRHistoricalAckBundle(self.ack,self.book,True,(),amendment_history_digest(()))
        self.inbox=IsolatedSettlementInbox(self.g)

    def recover(self,bundle=None,**kw):
        return self.inbox.recover_kr_historical_ack(**(dict(identity=self.ident,symbol=self.symbol,attempt_id="a",client_key="key-a",
                   bundle=bundle or self.bundle)|kw))

    def alter(self,**kw):
        row=self.raw|kw
        return replace(self.bundle,book=replace(self.book,rows=(row,),rows_sha256=raw_rows_digest((row,))))

    def position(self):
        with self.engine.connect() as c:
            return c.execute(sa.select(self.g.custody.c.holding).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol==self.symbol)).scalar_one()

    def state(self):
        with self.engine.connect() as c:
            return c.execute(sa.select(self.g.attempts.c.attempt_state).where(self.g.attempts.c.attempt_id=="a")).scalar_one()

    def test_retained_original_ack_then_exact_fill_after_restart(self):
        self.make()
        self.assertEqual("UNRESOLVED",self.state());self.assertEqual(107,self.position())
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.recover())
        self.assertEqual("ACKED",self.state());self.assertEqual(107,self.position());self.assertEqual(0,self.count(applications))
        self.inbox=IsolatedSettlementInbox(self.g)
        self.assertEqual("ACK_ALREADY_BOUND",self.recover())
        receipt=receive_native_kr_sell(self.inbox,identity=self.ident,symbol=self.symbol,attempt_id="a",client_key="key-a",
                                     broker_order_no=self.odno,requested_qty=53,book=self.book)
        self.assertEqual("APPLIED",self.inbox.drain(receipt));self.assertEqual(54,self.position())
        self.assertEqual("APPLIED",self.inbox.drain(receipt));self.assertEqual(54,self.position())
        self.assertEqual("ACK_ALREADY_BOUND",self.recover());self.assertEqual(["a"],self.transport.requests)
        with self.engine.connect() as c:
            row=c.execute(sa.select(applications)).mappings().one()
            self.assertEqual((53,Decimal(1272053)),(row["applied_qty"],row["applied_notional"]))

    def test_terminal_native_ack_replay_one_identity_read(self):
        self.make()
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.recover())
        receipt=receive_native_kr_sell(self.inbox,identity=self.ident,symbol=self.symbol,attempt_id="a",client_key="key-a",
                                     broker_order_no=self.odno,requested_qty=53,book=self.book)
        self.assertEqual("APPLIED",self.inbox.drain(receipt))
        self.inbox=IsolatedSettlementInbox(self.g)
        reads=[]
        def record(conn,cursor,statement,parameters,context,executemany):
            if "FROM cc_v4_iso_ack" in statement and statement.lstrip().upper().startswith("SELECT"):
                reads.append(statement)
        sa.event.listen(self.engine,"before_cursor_execute",record)
        try:
            for _ in range(100):
                self.assertEqual("ACK_ALREADY_BOUND",self.recover())
        finally:
            sa.event.remove(self.engine,"before_cursor_execute",record)
        print(f"KR_NATIVE_TERMINAL_ACK_REPLAY identity_reads={len(reads)}")
        self.assertEqual(100,len(reads))
        self.assertEqual(54,self.position())
        self.assertEqual(1,self.count(applications))
        self.assertEqual(1,self.count(self.g.ack_bindings))
        self.assertEqual(["a"],self.transport.requests)

    def test_missing_original_ack_cannot_guess_even_matching_book(self):
        self.make()
        with self.assertRaises(SettlementConflict):self.recover(replace(self.bundle,receipt=None))
        with self.assertRaisesRegex(SettlementConflict,"KR_RETAINED_ORIGINAL_ACK_REQUIRED"):
            self.inbox.bind_ack(identity=self.ident,symbol=self.symbol,attempt_id="a",client_key="key-a",
                    broker_order_no=self.odno,exchange="KRX",proof_digest="guess",authoritative_ack=True)
        self.assertEqual("UNRESOLVED",self.state());self.assertEqual(0,self.count(self.g.ack_bindings));self.assertEqual(107,self.position())
        self.assertIsNone(self.fence.arm(scope=self.scope,identity=self.ident,symbol=self.symbol,attempt_id="a",
                          writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True))

    def test_invalid_scope_token_or_retained_response(self):
        self.make()
        for a in (replace(self.ack,intent=self.ack.intent|{"portfolio_epoch_id":"different"}),
                  replace(self.ack,intent=self.ack.intent|{"position_cycle_id":"other"}),
                  replace(self.ack,dispatch_token_digest="a"*64),
                  replace(self.ack,source="BALANCE_MATCH"),
                  replace(self.ack,received_at=self.submitted-timedelta(seconds=1)),
                  replace(self.ack,response={"rt_cd":"1","output":{"ODNO":self.odno}}),
                  replace(self.ack,response=self.ack.response|{"_stub":True})):
            with self.assertRaises(SettlementConflict):self.recover(replace(self.bundle,receipt=a))
        self.assertEqual(0,self.count(self.g.ack_bindings));self.assertEqual("UNRESOLVED",self.state())

    def test_incomplete_ambiguous_and_mismatched_original_rows(self):
        self.make()
        for b in (self.alter(ord_dvsn_cd="00"),self.alter(ord_tmd="093319"),self.alter(ord_tmd="093325"),
                  self.alter(pdno="000002"),self.alter(ord_dt="20261223"),self.alter(sll_buy_dvsn_cd="02"),
                  self.alter(tot_ccld_qty="52",rmn_qty="1"),self.alter(cncl_cfrm_qty="1"),
                  self.alter(tot_ccld_amt="1272053.5"),self.alter(odno="0000000009"),
                  replace(self.bundle,book=replace(self.book,complete=False)),
                  replace(self.bundle,book=replace(self.book,rows=(self.raw,self.raw),rows_sha256=raw_rows_digest((self.raw,self.raw)))),
                  replace(self.bundle,amendment_history_complete=False),
                  replace(self.bundle,amendment_history=({"original_order_no":self.odno},),
                          amendment_history_sha256=amendment_history_digest(({"original_order_no":self.odno},)))):
            with self.assertRaises(SettlementConflict):self.recover(b)
        self.assertEqual(0,self.count(self.g.ack_bindings));self.assertEqual(107,self.position())

    def test_no_resend_when_receipt_arrives_before_spent_permit_is_consumed(self):
        self.make(send=False)
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.recover())
        self.assertEqual("FINAL_PREIO_FENCED",self.fence.dispatch_fake(self.permit,self.transport,verified_fresh_quote=True))
        self.assertEqual([],self.transport.requests);self.assertEqual(107,self.position())

    def test_atomic_rollback_on_ack_insert_and_retry(self):
        self.make()
        def fail(conn,cursor,statement,params,context,executemany):
            if statement.startswith("INSERT INTO cc_v4_iso_ack"):raise RuntimeError("injected ACK insert failure")
        sa.event.listen(self.engine,"before_cursor_execute",fail)
        try:
            with self.assertRaisesRegex(RuntimeError,"injected"):self.recover()
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail)
        self.assertEqual(0,self.count(self.g.ack_bindings));self.assertEqual("UNRESOLVED",self.state())
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.recover())
        self.assertEqual(107,self.position())

    def test_conflicting_original_number_bound_elsewhere_fences_both(self):
        self.make()
        peer=self.identity(life="life3")
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("b",ident=peer,symbol="B"))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.inbox.bind_ack(identity=peer,symbol="B",attempt_id="b",client_key="key-b",
                        broker_order_no=self.odno,exchange="KRX",proof_digest="peer",authoritative_ack=True))
        self.assertEqual("ACK_ORDER_ALREADY_BOUND_FENCED",self.recover())
        self.assertEqual("UNRESOLVED",self.state());self.assertEqual(1,self.count(self.g.ack_bindings));self.assertEqual(107,self.position())
        with self.engine.connect() as c:
            rows=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol.in_((self.symbol,"B")))).mappings().all()
            self.assertTrue(all(r["uncertain"] and r["uncertain_reason"]=="ACK_IDENTITY_CONFLICT" for r in rows))

    def test_writer_term_or_position_cycle_change_cannot_bind_old_receipt(self):
        self.make()
        new=self.identity(life="unrelated-new-cycle",action="SELL:STOP_PARTIAL")
        with self.assertRaises(SettlementConflict):self.recover(identity=new)
        with self.engine.begin() as c:
            c.execute(self.g.writer.update().where(self.g.writer.c.market=="KR").values(term=2))
        with self.assertRaisesRegex(SettlementConflict,"KR_RETAINED_UNRESOLVED_ATTEMPT_UNPROVEN"):
            self.recover()
        self.assertEqual(0,self.count(self.g.ack_bindings))
        self.assertEqual("UNRESOLVED",self.state());self.assertEqual(107,self.position())
