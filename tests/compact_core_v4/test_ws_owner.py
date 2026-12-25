from datetime import date, datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor
import unittest
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.ws_owner import ScopedWSOwner, WSOwner, WSPhase


class WSOwnerContract(unittest.TestCase):
    def setUp(self):
        self.scope = Scope("US", "isolated", date(2026,12,23), "epoch")
        self.owner = WSOwner(self.scope, "native1", "g1", 1)
        self.next = WSOwner(self.scope, "native2", "g2", 2)
        self.store = ScopedWSOwner()
        self.now = datetime(2026,12,23,15,0,1,tzinfo=timezone.utc)
        self.row = dict(market="US", symbol="TQQQ", requested_symbol="TQQQ",
                        source="KIS_WEBSOCKET_COLLECTOR", source_identity="KIS_WS_PARSED_SYMBOL",
                        collector_generation="g1", exchange="NASDAQ",
                        received_at=self.now.timestamp(), last="100", bid="99", ask="101")
        self.fresh = dict(now=self.now, max_source_age=timedelta(seconds=2),
                          max_observed_age=timedelta(seconds=2), require_two_sided=True)

    def acquire(self, owner=None, phase=WSPhase.TRADE_AM, **flags):
        return self.store.acquire(owner or self.owner, phase=phase,
            **(dict(subscriber_enabled=True, native_network_allowed=True, verified_owner=True) | flags))

    def ack(self, owner=None, **kwargs):
        return self.store.acknowledge(owner or self.owner, "TQQQ",
            **(dict(exchange="NASDAQ", native_ack_verified=True) | kwargs))

    def publish(self, owner=None, **changes):
        return self.store.publish_native(owner or self.owner, "TQQQ", self.row | changes, local_sequence=1)

    def test_prep_scan_does_not_inhibit_trade_owner(self):
        self.assertFalse(self.acquire(phase=WSPhase.PREP_SCAN))
        self.assertTrue(self.acquire(phase=WSPhase.OPENING_OBSERVER))
        self.assertTrue(self.acquire(phase=WSPhase.TRADE_AM))
        self.assertTrue(self.acquire(phase=WSPhase.TRADE_PM))

    def test_disabled_or_unverified_collector_cannot_preempt_enabled(self):
        for flag in ("subscriber_enabled","native_network_allowed","verified_owner"):
            self.assertFalse(self.acquire(**{flag:False}))
        self.assertTrue(self.acquire(self.next))
        self.assertFalse(self.acquire())

    def test_request_is_not_ack_and_no_book_invention(self):
        self.assertTrue(self.acquire())
        self.assertFalse(self.publish())
        self.assertFalse(self.ack(native_ack_verified=False))
        self.assertFalse(self.publish())
        self.assertTrue(self.ack())
        self.assertFalse(self.ack(exchange="NYSE"))
        self.assertFalse(self.publish(exchange="NYSE"))
        self.assertTrue(self.publish(bid=None,ask=None))
        self.assertIsNone(self.store.read(self.scope,"TQQQ",**self.fresh))
        self.assertIsNotNone(self.store.read(self.scope,"TQQQ",**(self.fresh|dict(require_two_sided=False))))

    def test_no_duplicate_owner_or_stale_generation_after_retirement(self):
        self.assertTrue(self.acquire())
        self.assertTrue(self.ack())
        self.assertTrue(self.publish())
        self.assertIsNotNone(self.store.read(self.scope,"TQQQ",**self.fresh))
        self.assertFalse(self.acquire(self.next))
        self.assertFalse(self.store.retire(self.owner,verified_disconnect=False))
        self.assertTrue(self.store.retire(self.owner,verified_disconnect=True))
        self.assertIsNone(self.store.read(self.scope,"TQQQ",**self.fresh))
        self.assertFalse(self.acquire())
        self.assertFalse(self.acquire(WSOwner(self.scope,"native3","g1",3)))
        self.assertTrue(self.acquire(self.next))
        self.assertFalse(self.ack())
        self.assertFalse(self.publish(self.next,collector_generation="g2"))
        self.assertTrue(self.ack(self.next))
        self.assertFalse(self.publish(self.next))
        self.assertTrue(self.publish(self.next,collector_generation="g2"))
        self.assertFalse(self.store.retire(self.owner,verified_disconnect=True))
        self.assertEqual("g2",self.store.read(self.scope,"TQQQ",**self.fresh).event.generation)

    def test_concurrent_owner_claim_only_one_wins(self):
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(self.acquire, (self.owner,self.next)))
        self.assertEqual(1,sum(results))

    def test_kr_native_clock_and_wrong_scope(self):
        kr=Scope("KR","isolated", date(2026,12,24),"epoch")
        owner=WSOwner(kr,"kr","k1",1)
        self.assertTrue(self.acquire(owner))
        self.assertTrue(self.store.acknowledge(owner,"005930",exchange=None,native_ack_verified=True))
        receipt=datetime(2026,12,24,1,0,1,tzinfo=timezone.utc)
        row=dict(market="KR",symbol="005930",requested_symbol="005930",source="KIS_WEBSOCKET",
            source_identity="KIS_WS_PARSED_SYMBOL",shared_generation="k1",received_at=receipt.timestamp(),
            stck_bsop_date="20261224",stck_cntg_hour="100000",last="100",bid="99",ask="101")
        self.assertTrue(self.store.publish_native(owner,"005930",row,local_sequence=1))
        self.assertFalse(self.store.publish_native(owner,"005930",row|dict(shared_generation="old"),local_sequence=2))
        self.assertIsNotNone(self.store.read(kr,"005930",**(self.fresh|dict(now=receipt,require_exchange_clock=True))))
        self.assertIsNone(self.store.read(Scope("KR","other",kr.trading_date,"epoch"),"005930",**self.fresh))
        self.assertIsNone(self.store.read(kr,"005930",**(self.fresh|dict(now=receipt+timedelta(seconds=3)))))
