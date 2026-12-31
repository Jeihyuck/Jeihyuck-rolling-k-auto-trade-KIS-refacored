"""Exact terminal US_STANDARD receipt replay via complete session receipt path."""
from dataclasses import replace
from unittest.mock import patch
from decimal import Decimal
import unittest
import sqlalchemy as sa
from trader.settlement.schema import applications,evidence
from trader.settlement.core import SettlementConflict
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
import test_us_session_runtime as fixture


class USExactTerminalReplay(unittest.TestCase):
    setUp=fixture.MandatoryProtectionRuntime.setUp
    tearDown=fixture.MandatoryProtectionRuntime.tearDown
    start=fixture.MandatoryProtectionRuntime.start
    reopen=fixture.MandatoryProtectionRuntime.reopen
    put_hard=fixture.MandatoryProtectionRuntime.put_hard

    def test_hundred_full_us_receipt_replays_read_only_and_exact(self):
        self.start()
        c,a,r=self.put_hard()
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(c,**a,**r).status)
        ident=r["identity"]
        permit=self.runtime.arm_sell(identity=ident,symbol="A",attempt_id="hard",writer_term=1,
            custody_snapshot_id="snap",verified_fresh_quote=True)
        self.assertIsNotNone(permit)
        self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_sell_fake(permit,FakeTransport(),verified_fresh_quote=True))
        rt=self.runtime.receipts
        self.assertEqual("ACK_BOUND_NO_DISPATCH",fixture.ack(self.runtime,ident,"A","hard","hard-key","order-123","SELL"))
        def receive(obs,authoritative=True):
            return self.runtime.receipts.receive(identity=ident,symbol="A",attempt_id="hard",
                observation=obs,authoritative_fill=authoritative)
        part=fixture.receipt(ident,"hard-key","order-123","SELL",10,4,"93.125")
        full=fixture.receipt(ident,"hard-key","order-123","SELL",10,10,"93.25")
        self.assertEqual("APPLIED",rt.drain(receive(part)))
        d=receive(full);self.assertEqual("APPLIED",rt.drain(d))
        # Replay after restart and no mutation of any original evidence, cash,
        # reservation, custody or application, including prior partial fill.
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        self.runtime=self.reopen()
        def snapshot():
            with self.engine.connect() as db:
                return tuple(db.execute(sa.select(t)).mappings().all() for t in
                    (self.g.receipts,self.g.reservations,self.g.custody,self.buy.cash,applications,evidence))
        self.assertEqual(d,receive(full)) # build immutable statement, no state cache
        before=snapshot()
        self.assertEqual(Decimal("932.50000000"),before[4][0]["applied_notional"])
        queries=[];writes=[]
        def count(conn,cursor,stmt,params,context,executemany):
            queries.append(stmt)
            if stmt.lstrip().upper().startswith(("INSERT ","UPDATE ","DELETE ")):writes.append(stmt)
        def replay():
            for _ in range(100):
                self.assertEqual(d,receive(full))
                self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        sa.event.listen(self.engine,"before_cursor_execute",count)
        try:
            # Bypass the combined exact replay only; its miss still enters the
            # original guarded locked receive. Compare against that path.
            def guarded_miss(identity,symbol,attempt,obs):
                self.runtime.receipts._linked(side=obs.side,identity=identity,symbol=symbol,attempt_id=attempt,client_key=obs.client_order_key)
                return None
            with patch.object(self.runtime.receipts._exact_receive_proof,"read",side_effect=guarded_miss):
                replay()
            old,old_writes=len(queries),len(writes);queries.clear();writes.clear()
            replay()
            new,new_writes=len(queries),len(writes)
        finally:sa.event.remove(self.engine,"before_cursor_execute",count)
        self.assertEqual(before,snapshot())
        self.assertLess(new,old);self.assertEqual(0,new_writes)
        print(f"V4_US_EXACT_REPLAY_FIXTURE repeats=100 old_sql={old} new_sql={new} old_lock_writes={old_writes} new_writes={new_writes}")
        # Wrong broker order/unauthoritative observation cannot take fast path.
        with self.assertRaises(SettlementConflict):receive(replace(full,broker_order_no="different"))
        with self.assertRaises(SettlementConflict):receive(full,False)
        # Existing stale partial evidence remains legacy replay; never treated
        # as a full terminal economic proof or used to advance quantities.
        with patch.object(self.runtime.receipts.sell,"_exact_terminal_standard_replay",wraps=self.runtime.receipts.sell._exact_terminal_standard_replay) as fast:
            self.assertEqual("APPLIED",self.runtime.receipts.drain(receive(part)))
            fast.assert_not_called()
        self.assertEqual(before,snapshot())
