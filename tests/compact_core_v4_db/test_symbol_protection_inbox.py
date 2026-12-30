"""A blocked PB1 symbol cannot stall a healthy protection advisory."""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from decimal import Decimal
import unittest
import sqlalchemy as sa
import test_reservation_gateway as fixture
from trader.compact_core_v4.decision_events import Scope,Lane,DecisionEvent,EventKind,DecisionWorkset
from trader.compact_core_v4.decision_inputs import bind_quote
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.decision_reservation_handoff import IsolatedDecisionReservationHandoff
from trader.execution_state import SemanticActionIdentity
from datetime import datetime,timezone


class SymbolProtectionInbox(unittest.TestCase):
    setUp=fixture.ReservationGatewayContract.setUp
    count=fixture.ReservationGatewayContract.count
    def tearDown(self):
        self.inbox.metadata.drop_all(self.engine)
        fixture.ReservationGatewayContract.tearDown(self)
    def initialize(self,market,n=2):
        self.s=Scope(market,self.scope.account,self.scope.trading_date,self.scope.epoch)
        self.owner="PB1" if market=="KR" else "US_STANDARD"
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.handoff=IsolatedDecisionReservationHandoff(self.inbox,self.g)
        self.inbox.metadata.drop_all(self.engine);self.inbox.metadata.create_all(self.engine)
        self.inbox.initialize(self.s,Lane.PB1_PROTECTION,capacity=2*n+2,term=1)
        symbols=tuple(str(100000+i) if market=="KR" else f"S{i}" for i in range(n))
        self.work=DecisionWorkset(self.s,frozenset(symbols),frozenset(),frozenset())
        return symbols
    def q(self,symbol,seq=1):
        at=datetime(2026,12,24,1 if self.s.market=="KR" else 15,tzinfo=timezone.utc)+timedelta(seconds=seq)
        e=DecisionEvent(self.s,symbol,EventKind.QUOTE,"fake-ws","g",seq,at,at)
        return bind_quote(QuoteSnapshot(e,Decimal(94),Decimal(94),Decimal(95)),self.work)[0]
    def claim(self,term=1):
        return self.inbox.claim_next_pb1_symbol(self.s,term=term)
    def test_3_10_20_30_holdings_preserve_per_symbol_fifo(self):
        for market in ("KR","US"):
            for n in (3,10,20,30):
                symbols=self.initialize(market,n)
                for sym in symbols:
                    self.assertEqual("QUEUED",self.inbox.offer(self.q(sym)))
                    self.assertEqual("QUEUED",self.inbox.offer(self.q(sym,2)))
                blocked=self.claim()
                self.assertEqual(symbols[0],blocked.item.event.symbol)
                self.assertIsNone(self.inbox.claim_next(self.s,Lane.PB1_PROTECTION,term=1))
                # Each available symbol gets one turn, retaining its own FIFO.
                for seq in (1,2):
                    for sym in sorted(symbols[1:]):
                        claim=self.claim();self.assertEqual(self.q(sym,seq),claim.item)
                        self.assertTrue(self.inbox.finish(claim))
                self.assertIsNone(self.claim())
                self.assertTrue(self.inbox.finish(blocked,retry=True))
                first=self.claim();self.assertEqual(blocked.item,first.item)
                self.assertTrue(self.inbox.finish(first))
                self.assertEqual(self.q(symbols[0],2),self.claim().item)
    def test_five_concurrent_claims_and_takeover(self):
        symbols=self.initialize("US",5)
        for sym in symbols:self.inbox.offer(self.q(sym))
        self.inbox.offer(self.q(symbols[0],2))
        with ThreadPoolExecutor(max_workers=5) as executor:
            claims=list(executor.map(lambda _:self.claim(),range(5)))
        self.assertCountEqual(symbols,[c.item.event.symbol for c in claims])
        self.assertIsNone(self.claim())
        self.assertFalse(self.inbox.takeover(self.s,Lane.PB1_PROTECTION,prior_term=1,new_term=2,isolated_owner_stopped=False))
        self.assertTrue(self.inbox.takeover(self.s,Lane.PB1_PROTECTION,prior_term=1,new_term=2,isolated_owner_stopped=True))
        for claim in claims:self.assertFalse(self.inbox.finish(claim))
        self.assertIsNone(self.claim())
        recovered=[self.claim(2) for _ in symbols]
        self.assertCountEqual(symbols,[c.item.event.symbol for c in recovered])
        self.assertIsNone(self.claim(2))
    def test_failed_claim_does_not_advance_durable_cursor_or_takeover_fence(self):
        a,b,c=self.configure_quota("US",3)
        for sym in (a,b,c):self.assertEqual("QUEUED",self.inbox.offer(self.q(sym)))
        first=self.claim()
        self.assertEqual(a,first.item.event.symbol);self.assertTrue(self.inbox.finish(first,retry=True))
        lane=self.inbox.lanes
        def cursor():
            with self.engine.connect() as conn:
                return conn.execute(sa.select(lane.c.last_claimed_symbol)).scalar_one()
        self.assertEqual(a,cursor());self.assertIsNone(self.claim(2));self.assertEqual(a,cursor())
        if self.engine.dialect.name=="postgresql":
            # Force an actual database constraint violation in the modifying
            # CTE after the candidate event is selected. Both writes roll back.
            self.assertEqual("S1",b)
            with self.engine.begin() as db:
                db.execute(sa.text("ALTER TABLE cc_v4_iso_decision_lane ADD CONSTRAINT fixture_cursor_failure CHECK (last_claimed_symbol <> 'S1')"))
            try:
                with self.assertRaises(sa.exc.IntegrityError):self.claim()
            finally:
                with self.engine.begin() as db:
                    db.execute(sa.text("ALTER TABLE cc_v4_iso_decision_lane DROP CONSTRAINT fixture_cursor_failure"))
        else:
            def fail_after_claim(conn,db_cursor,statement,params,context,executemany):
                if "UPDATE CC_V4_ISO_DECISION_LANE SET LAST_CLAIMED_SYMBOL" in statement.upper():
                    raise RuntimeError("fixture cursor update failure")
            sa.event.listen(self.engine,"before_cursor_execute",fail_after_claim)
            try:
                with self.assertRaises(RuntimeError):self.claim()
            finally:sa.event.remove(self.engine,"before_cursor_execute",fail_after_claim)
        self.assertEqual(a,cursor())
        self.engine.dispose();self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.assertEqual(b,self.claim().item.event.symbol)
        self.assertEqual(b,cursor())
        self.assertTrue(self.inbox.takeover(self.s,Lane.PB1_PROTECTION,prior_term=1,new_term=2,isolated_owner_stopped=True))
        self.assertEqual(b,cursor())
        self.assertIsNone(self.claim(1))
        self.assertEqual(c,self.claim(2).item.event.symbol)

    def test_claim_cursor_uses_one_postgres_mutating_roundtrip(self):
        a,b=self.configure_quota("US",2)
        for sym in (a,b):self.assertEqual("QUEUED",self.inbox.offer(self.q(sym)))
        statements=[]
        def counted(conn,cursor,stmt,params,context,executemany):statements.append(stmt.upper())
        sa.event.listen(self.engine,"before_cursor_execute",counted)
        try:self.assertEqual(a,self.claim().item.event.symbol)
        finally:sa.event.remove(self.engine,"before_cursor_execute",counted)
        changing=[s for s in statements if "UPDATE CC_V4_ISO_DECISION_EVENT" in s
            or "UPDATE CC_V4_ISO_DECISION_LANE SET LAST_CLAIMED_SYMBOL" in s]
        if self.engine.dialect.name=="postgresql":
            self.assertEqual(1,len(changing));self.assertIn("WITH CLAIMED_ADVISORY",changing[0])
            self.assertIn("UPDATE CC_V4_ISO_DECISION_EVENT",changing[0])
            self.assertIn("UPDATE CC_V4_ISO_DECISION_LANE SET LAST_CLAIMED_SYMBOL",changing[0])
        else:self.assertEqual(2,len(changing))
        with self.engine.connect() as db:
            self.assertEqual(a,db.execute(sa.select(self.inbox.lanes.c.last_claimed_symbol)).scalar_one())
        self.assertEqual(b,self.claim().item.event.symbol)

    def test_symbol_a_block_does_not_prevent_b_reservation(self):
        a,b=self.initialize("KR")
        with self.engine.begin() as c:
            for sym,uncertain in ((a,True),(b,False)):
                c.execute(self.g.custody.insert().values(market="KR",account=self.account,
                     symbol=sym,snapshot_id="native",holding=10,orderable=10,uncertain=uncertain))
                c.execute(self.g.binding.insert().values(market="KR",account=self.account,
                     epoch=self.s.epoch,owner="PB1",lifecycle=sym,symbol=sym))
        for sym in (a,b):self.inbox.offer(self.q(sym))
        self.inbox.offer(self.q(a,2))
        def reserve(claim):
            sym=claim.item.event.symbol
            identity=SemanticActionIdentity("practice",self.account,"KR",self.s.epoch,"PB1",sym,"SELL:FINAL_STOP",self.s.trading_date)
            return self.handoff.reserve_then_complete(claim,identity=identity,attempt_id=sym,client_order_key="c-"+sym,
                    qty=10,writer_term=1,custody_snapshot_id="native",verified_fresh_custody=True)
        ca=self.claim()
        self.assertNotEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",reserve(ca).status)
        cb=self.claim()
        self.assertEqual(b,cb.item.event.symbol)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",reserve(cb).status)
        self.assertEqual("ALREADY_LINKED_NO_DISPATCH",reserve(cb).status)
        self.assertEqual(1,self.count(self.g.reservations))
        self.assertIsNone(self.claim())
    def test_tampered_claimed_projection_fails_closed(self):
        a,b=self.initialize("KR")
        for sym in (a,b):self.inbox.offer(self.q(sym))
        claim=self.claim()
        with self.engine.begin() as c:c.execute(self.inbox.events.update().where(self.inbox.events.c.identity==claim.identity).values(symbol=b))
        with self.assertRaises(ValueError):self.claim()
        self.assertFalse(self.inbox.finish(claim))

    def configure_quota(self,market,n=2,quota=2):
        symbols=self.initialize(market,n)
        self.inbox.metadata.drop_all(self.engine);self.inbox.metadata.create_all(self.engine)
        self.inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=quota,term=1)
        return symbols

    def test_flooded_symbol_reserves_capacity_for_other_holdings(self):
        for market in ("KR","US"):
            for n in (3,10,20,30):
                symbols=self.configure_quota(market,n)
                a=symbols[0]
                self.assertEqual("QUEUED",self.inbox.offer(self.q(a)))
                self.assertEqual("QUEUED",self.inbox.offer(self.q(a,2)))
                # Claimed work must continue to occupy its symbol's slot.
                blocked=self.claim()
                for seq in range(3,3+2*n):
                    self.assertEqual("SYMBOL_BACKPRESSURE",self.inbox.offer(self.q(a,seq)))
                self.assertEqual("DUPLICATE",self.inbox.offer(self.q(a)))
                for sym in symbols[1:]:
                    for seq in (1,2):
                        self.assertEqual("QUEUED",self.inbox.offer(self.q(sym,seq)))
                self.assertEqual(2*n,self.count(self.inbox.events))
                for seq in (1,2):
                    for sym in sorted(symbols[1:]):
                        claim=self.claim()
                        self.assertEqual(self.q(sym,seq),claim.item)
                        self.assertTrue(self.inbox.finish(claim))
                self.assertIsNone(self.claim())
                self.assertTrue(self.inbox.finish(blocked,retry=True))
                self.assertEqual("SYMBOL_BACKPRESSURE",self.inbox.offer(self.q(a,3)))
                # Exact retry is not confused with a new event; admitted FIFO
                # remains unchanged and DONE does not consume a slot.
                recovered=self.claim()
                self.assertEqual(blocked.item,recovered.item)
                self.assertTrue(self.inbox.finish(recovered))
                self.assertEqual("QUEUED",self.inbox.offer(self.q(a,3)))
                for seq in (2,3):
                    claim=self.claim()
                    self.assertEqual(self.q(a,seq),claim.item)
                    self.assertTrue(self.inbox.finish(claim))
                self.assertEqual("DUPLICATE",self.inbox.offer(self.q(a,3)))
                self.assertEqual(2*n+1,self.count(self.inbox.events))

    def test_concurrent_flood_cannot_exceed_quota(self):
        symbols=self.configure_quota("US",5,quota=1)
        items=[self.q(symbols[0],i) for i in range(1,26)]+[self.q(s) for s in symbols[1:]]
        with ThreadPoolExecutor(max_workers=5) as executor:
            results=list(executor.map(self.inbox.offer,items))
        self.assertEqual(1,results[:25].count("QUEUED"))
        self.assertEqual(24,results[:25].count("SYMBOL_BACKPRESSURE"))
        self.assertEqual(["QUEUED"]*4,results[25:])
        self.assertEqual(5,self.count(self.inbox.events))
        self.assertCountEqual(symbols,[self.claim().item.event.symbol for _ in symbols])
        self.assertIsNone(self.claim())

    def test_persisted_membership_and_conflict_not_overridden_by_caller(self):
        from dataclasses import replace
        a,b=self.configure_quota("US",quota=1)
        inp=self.q(a)
        self.assertEqual("QUEUED",self.inbox.offer(inp))
        # Same native event identity, different executable price is a conflict
        # even when the quota has already been exhausted.
        q=QuoteSnapshot(inp.event,Decimal(93),Decimal(93),Decimal(94))
        self.assertEqual("IDENTITY_CONFLICT",self.inbox.offer(bind_quote(q,self.work)[0]))
        extra=replace(self.work,pb1_holdings=self.work.pb1_holdings|{"EXTRA"})
        q=QuoteSnapshot(replace(inp.event,symbol="EXTRA"),Decimal(94),Decimal(94),Decimal(95))
        self.assertEqual("SYMBOL_UNPROVEN",self.inbox.offer(bind_quote(q,extra)[0]))
        with self.assertRaises(sa.exc.IntegrityError):
            self.inbox.initialize_pb1_symbols(extra,capacity_per_symbol=10,term=2)
        restarted=IsolatedDurableDecisionInbox(self.engine)
        self.assertEqual("SYMBOL_BACKPRESSURE",restarted.offer(self.q(a,2)))
        self.assertEqual("QUEUED",restarted.offer(self.q(b)))

    def test_immediate_protection_admission_guard_roundtrips(self):
        """No buffering delay; same two quote admissions per each holding."""
        for market in ("KR","US"):
            for n in (3,10,20,30):
                with self.subTest(market=market,holdings=n):
                    symbols=self.configure_quota(market,n,quota=2)
                    reads=[];statements=[]
                    def count(conn,cursor,statement,params,context,executemany):
                        statements.append(statement)
                        if statement.lstrip().upper().startswith("SELECT") and (
                            "cc_v4_iso_decision_symbol" in statement or "count(" in statement.lower()):
                            reads.append(statement)
                    sa.event.listen(self.engine,"before_cursor_execute",count)
                    try:
                        for seq in (1,2):
                            for symbol in symbols:
                                self.assertEqual("QUEUED",self.inbox.offer(self.q(symbol,seq)))
                    finally:
                        sa.event.remove(self.engine,"before_cursor_execute",count)
                    total=2*n
                    print(f"PROTECTION_ADMISSION {market} holdings={n} quotes={total} guard_reads={len(reads)} sql={len(statements)}")
                    self.assertEqual(total,len(reads))
                    # A fresh quote needs only the lane lock, combined exact
                    # replay/capacity proof and insert (SQLite adds one lock write).
                    per_quote=4 if self.engine.dialect.name=="sqlite" else 3
                    self.assertEqual(total*per_quote,len(statements))
                    # Neither a full symbol nor a duplicate corrupts capacity.
                    self.assertEqual("SYMBOL_BACKPRESSURE",self.inbox.offer(self.q(symbols[0],3)))
                    self.assertEqual("DUPLICATE",self.inbox.offer(self.q(symbols[0])))
                    for seq in (1,2):
                        for symbol in sorted(symbols):
                            claim=self.claim()
                            self.assertEqual(self.q(symbol,seq),claim.item)
                            self.assertTrue(self.inbox.finish(claim))
                    self.assertIsNone(self.claim())

    def test_combined_admission_preserves_global_quota_and_precedence(self):
        a,b=self.configure_quota("KR",2,quota=2)
        # Model a stricter persisted lane quota, still positive.
        with self.engine.begin() as c:
            c.execute(self.inbox.lanes.update().values(capacity=2))
        for seq in (1,2):
            self.assertEqual("QUEUED",self.inbox.offer(self.q(a,seq)))
        self.assertEqual("SYMBOL_BACKPRESSURE",self.inbox.offer(self.q(a,3)))
        self.assertEqual("BACKPRESSURE",self.inbox.offer(self.q(b)))
        self.assertEqual("DUPLICATE",self.inbox.offer(self.q(a,1)))
        claim=self.claim()
        self.assertTrue(self.inbox.finish(claim))
        self.assertEqual("QUEUED",self.inbox.offer(self.q(b)))
        self.assertEqual("BACKPRESSURE",self.inbox.offer(self.q(a,3)))

    def test_combined_projection_concurrent_replay_and_identity_conflict(self):
        for market in ("KR","US"):
            a,b=self.configure_quota(market,quota=1)
            item=self.q(a)
            with ThreadPoolExecutor(max_workers=5) as pool:
                results=list(pool.map(self.inbox.offer,[item]*20))
            self.assertEqual(1,results.count("QUEUED"))
            self.assertEqual(19,results.count("DUPLICATE"))
            self.assertEqual(1,self.count(self.inbox.events))
            bad=bind_quote(QuoteSnapshot(item.event,Decimal(92),Decimal(92),Decimal(93)),self.work)[0]
            self.assertEqual("IDENTITY_CONFLICT",self.inbox.offer(bad))
            self.assertEqual("SYMBOL_BACKPRESSURE",self.inbox.offer(self.q(a,2)))
            self.assertEqual("QUEUED",self.inbox.offer(self.q(b)))
            first=self.claim()
            self.assertEqual(item,first.item)
            self.assertTrue(self.inbox.finish(first))
            self.engine.dispose()
            self.inbox=IsolatedDurableDecisionInbox(self.engine)
            self.assertEqual("DUPLICATE",self.inbox.offer(item))
            self.assertEqual("IDENTITY_CONFLICT",self.inbox.offer(bad))
            self.assertEqual("QUEUED",self.inbox.offer(self.q(a,2)))
            self.assertEqual(3,self.count(self.inbox.events))
