import os
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.ws_owner import ScopedWSOwner, WSOwner, WSPhase
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry


class DurableWSLeaseTest(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory()
        self.url=("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated"
                  if os.getenv("CC_V4_ISOLATED_PG")=="1" else
                  f"sqlite:///{Path(self.tmp.name)/'ws.sqlite'}")
        self.engine=sa.create_engine(self.url)
        self.second_engine=sa.create_engine(self.url)
        self.registry=IsolatedWSLeaseRegistry(self.engine)
        self.registry.metadata.drop_all(self.engine)
        self.registry.metadata.create_all(self.engine)
        self.other=IsolatedWSLeaseRegistry(self.second_engine)
        self.scope=Scope("US","isolated",date(2026,12,23),"epoch1")
        self.owner=WSOwner(self.scope,"process1","g1",1)
        self.next=WSOwner(self.scope,"process2","g2",2)
        self.flags=dict(phase=WSPhase.TRADE_AM,subscriber_enabled=True,
                        native_network_allowed=True,verified_owner=True)

    def tearDown(self):
        self.registry.metadata.drop_all(self.engine)
        self.engine.dispose();self.second_engine.dispose();self.tmp.cleanup()

    def claim(self, owner=None, registry=None, **flags):
        return (registry or self.registry).acquire(owner or self.owner,**(self.flags|flags))

    def test_prep_and_disabled_never_create_durable_claim(self):
        self.assertFalse(self.claim(phase=WSPhase.PREP_SCAN))
        for flag in ("subscriber_enabled","native_network_allowed","verified_owner"):
            self.assertFalse(self.claim(**{flag:False}))
        with self.engine.connect() as c:
            for t in (self.registry.owners,self.registry.generations):
                self.assertEqual(0,c.execute(sa.select(sa.func.count()).select_from(t)).scalar_one())
        self.assertTrue(self.claim(self.next,registry=self.other))

    def test_two_independent_engines_cannot_claim_same_account(self):
        with ThreadPoolExecutor(max_workers=2) as pool:
            a=pool.submit(self.claim,self.owner,self.registry)
            b=pool.submit(self.claim,self.next,self.other)
            self.assertEqual(1,sum([a.result(),b.result()]))
        self.assertEqual(1,sum([self.registry.is_current(self.owner),self.other.is_current(self.next)]))

    def test_restart_same_token_and_am_pm_no_dual_owner(self):
        self.assertTrue(self.claim())
        self.engine.dispose()
        self.assertTrue(self.claim(registry=self.other,phase=WSPhase.TRADE_PM))
        self.assertTrue(self.other.is_current(self.owner))
        self.assertFalse(self.claim(self.next,registry=self.other))
        self.assertFalse(self.other.retire(self.next,verified_disconnect=True))
        self.assertFalse(self.other.retire(self.owner,verified_disconnect=False))
        self.assertTrue(self.other.is_current(self.owner))

    def test_epoch_and_date_change_never_bypass_previous_owner(self):
        new_scope=Scope("US","isolated",date(2026,12,24),"epoch2")
        new=WSOwner(new_scope,"new","g2",2)
        self.assertTrue(self.claim())
        self.assertFalse(self.claim(new,registry=self.other))
        self.assertFalse(self.other.retire(new,verified_disconnect=True))
        self.assertTrue(self.registry.retire(self.owner,verified_disconnect=True))
        self.assertFalse(self.claim(WSOwner(new_scope,"new","g1",2)))
        self.assertTrue(self.claim(new,registry=self.other))
        self.assertFalse(self.registry.is_current(self.owner))
        self.assertFalse(self.claim())
        self.assertFalse(self.registry.retire(self.owner,verified_disconnect=True))
        self.assertTrue(self.other.is_current(new))

    def test_independent_accounts_and_markets(self):
        self.assertTrue(self.claim())
        for scope in (Scope("US","other",self.scope.trading_date,"epoch1"),
                      Scope("KR","isolated",self.scope.trading_date,"epoch1")):
            owner=WSOwner(scope,"other","g1",1)
            self.assertTrue(self.claim(owner,registry=self.other))
            self.assertTrue(self.other.is_current(owner))

    def test_claim_to_local_gate_and_verified_disconnect_handoff(self):
        # Explicit supervisor sequence, no per-quote DB access. Stop/fence
        # local source before durable retirement; never infer stop from time.
        local=ScopedWSOwner()
        self.assertTrue(self.claim())
        self.assertTrue(self.registry.is_current(self.owner))
        self.assertTrue(local.acquire(self.owner,**self.flags))
        self.assertTrue(local.acknowledge(self.owner,"TQQQ",exchange="NASDAQ",native_ack_verified=True))
        now=datetime(2026,12,23,15,0,1,tzinfo=timezone.utc)
        row=dict(market="US",symbol="TQQQ",requested_symbol="TQQQ",source="KIS_WEBSOCKET_COLLECTOR",
                 source_identity="KIS_WS_PARSED_SYMBOL",collector_generation="g1",exchange="NASDAQ",
                 received_at=now.timestamp(),last="100",bid="99",ask="101")
        read=dict(now=now,max_source_age=timedelta(seconds=3),max_observed_age=timedelta(seconds=3),require_two_sided=True)
        self.assertTrue(local.publish_native(self.owner,"TQQQ",row,local_sequence=1))
        self.assertIsNotNone(local.read(self.scope,"TQQQ",**read))
        self.assertFalse(self.claim(self.next,registry=self.other))
        self.assertTrue(local.retire(self.owner,verified_disconnect=True))
        self.assertIsNone(local.read(self.scope,"TQQQ",**read))
        self.assertTrue(self.registry.retire(self.owner,verified_disconnect=True))
        self.assertTrue(self.claim(self.next,registry=self.other))
        self.assertFalse(local.publish_native(self.owner,"TQQQ",row,local_sequence=2))
        self.assertTrue(local.acquire(self.next,**self.flags))
        self.assertFalse(local.publish_native(self.next,"TQQQ",row|dict(collector_generation="g2"),local_sequence=1))
        self.assertTrue(local.acknowledge(self.next,"TQQQ",exchange="NASDAQ",native_ack_verified=True))
        self.assertFalse(local.publish_native(self.next,"TQQQ",row,local_sequence=1))
        self.assertTrue(local.publish_native(self.next,"TQQQ",row|dict(collector_generation="g2"),local_sequence=1))
        self.assertEqual("g2",local.read(self.scope,"TQQQ",**read).event.generation)

    def test_atomic_rollback_does_not_burn_generation_or_term(self):
        def fail_update(conn,cursor,statement,params,context,executemany):
            if statement.lstrip().upper().startswith("UPDATE CC_V4_ISO_WS_OWNER"):
                raise RuntimeError("synthetic interruption")
        sa.event.listen(self.engine,"before_cursor_execute",fail_update)
        try:
            with self.assertRaisesRegex(RuntimeError,"synthetic interruption"):
                self.claim()
        finally:
            sa.event.remove(self.engine,"before_cursor_execute",fail_update)
        self.assertFalse(self.other.is_current(self.owner))
        with self.other.engine.connect() as c:
            self.assertEqual(0,c.execute(sa.select(sa.func.count()).select_from(self.other.generations)).scalar_one())
        self.assertTrue(self.claim(registry=self.other))

    def test_native_ingress_quarantine_does_not_release_durable_owner(self):
        from trader.compact_core_v4.native_ws_ingress import NativeWSIngress,NativeSubscription
        from tests.compact_core_v4.test_native_ws_ingress import ack,us_trade
        self.assertTrue(self.claim())
        local=ScopedWSOwner()
        self.assertTrue(local.acquire(self.owner,**self.flags))
        ingress=NativeWSIngress(local,self.owner,[NativeSubscription("AAPL","NASDAQ")])
        now=datetime(2026,12,23,15,0,1,tzinfo=timezone.utc)
        self.assertTrue(ingress.record_sent(self.owner,"HDFSCNT0","DNASAAPL"))
        self.assertEqual("ACK",ingress.ingest(self.owner,ack("HDFSCNT0","DNASAAPL"),received_at=now).status)
        self.assertEqual(1,len(ingress.ingest(self.owner,"0|HDFSCNT0|1|"+us_trade(),received_at=now).quotes))
        self.assertEqual("FEED_QUARANTINED",ingress.ingest(self.owner,ack("(null)","","1","APPKEY ALREADY IN USE"),received_at=now).status)
        self.assertTrue(self.registry.is_current(self.owner))
        self.assertFalse(self.claim(self.next,registry=self.other))
        self.assertFalse(ingress.ingest(self.owner,"0|HDFSCNT0|1|"+us_trade(),received_at=now).quotes)
        # Synthetic supervisor supplies confirmed stop; only then allow replacement.
        self.assertTrue(self.registry.retire(self.owner,verified_disconnect=True))
        self.assertTrue(self.claim(self.next,registry=self.other))
        self.assertTrue(local.acquire(self.next,**self.flags))
        replacement=NativeWSIngress(local,self.next,[NativeSubscription("AAPL","NASDAQ")])
        self.assertFalse(replacement.ingest(self.next,"0|HDFSCNT0|1|"+us_trade(),received_at=now).quotes)
        self.assertTrue(replacement.record_sent(self.next,"HDFSCNT0","DNASAAPL"))
        self.assertEqual("ACK",replacement.ingest(self.next,ack("HDFSCNT0","DNASAAPL"),received_at=now).status)
        q,=replacement.ingest(self.next,"0|HDFSCNT0|1|"+us_trade(),received_at=now).quotes
        self.assertEqual("g2",q.event.generation)
