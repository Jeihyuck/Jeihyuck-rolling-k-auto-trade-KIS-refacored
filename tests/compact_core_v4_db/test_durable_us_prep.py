import os
from pathlib import Path
from tempfile import TemporaryDirectory
from concurrent.futures import ThreadPoolExecutor
import unittest
from unittest.mock import patch
import sqlalchemy as sa
from tests.compact_core_v4.test_us_prep_freeze import fixture,commitments
from trader.compact_core_v4.us_prep_freeze import freeze_us_prep
from trader.compact_core_v4.durable_us_prep import IsolatedUSPrepJournal

class DurableUSPrepTest(unittest.TestCase):
    def setUp(self):
        # This replay fixture uses the same explicitly known December 2026
        # exchange calendar as its pure PREP producer tests. The DB CI omits YAML.
        loaded=patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None)
        loaded.start();self.addCleanup(loaded.stop)
        self.tmp=TemporaryDirectory()
        if os.getenv("CC_V4_ISOLATED_PG")=="1":
            self.url="postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated"
        else:self.url=f"sqlite:///{Path(self.tmp.name)/'prep.sqlite'}"
        self.engine=sa.create_engine(self.url)
        self.journal=IsolatedUSPrepJournal(self.engine)
        self.journal.metadata.drop_all(self.engine);self.journal.metadata.create_all(self.engine)
        self.source,self.symbols,self.daily,self.lock=fixture()
        self.snap=freeze_us_prep(self.source,self.symbols,self.daily,self.symbols[:21],self.lock)
        self.exp=commitments(self.snap,self.source.generation)

    def tearDown(self):
        self.journal.metadata.drop_all(self.engine);self.engine.dispose();self.tmp.cleanup()

    def test_restart_exact_and_no_scope_overwrite(self):
        self.assertEqual("FROZEN",self.journal.freeze(self.snap,**self.exp))
        self.engine.dispose()
        self.journal=IsolatedUSPrepJournal(self.engine)
        self.assertEqual(self.snap,self.journal.restore(**self.exp))
        self.assertEqual("DUPLICATE",self.journal.freeze(self.snap,**self.exp))
        changed=freeze_us_prep(self.source,self.symbols,self.daily,self.symbols[:20],self.lock)
        other=commitments(changed,self.source.generation)
        self.assertEqual("PREP_SCOPE_CONFLICT",self.journal.freeze(changed,**other))
        with self.assertRaises(ValueError):self.journal.restore(**other)
        self.assertEqual(self.snap,self.journal.restore(**self.exp))

    def test_concurrent_same_scope_one_winner(self):
        changed=freeze_us_prep(self.source,self.symbols,self.daily,self.symbols[:20],self.lock)
        with ThreadPoolExecutor(max_workers=2) as workers:
            a=workers.submit(self.journal.freeze,self.snap,**self.exp)
            b=workers.submit(self.journal.freeze,changed,**commitments(changed,self.source.generation))
            self.assertCountEqual(["FROZEN","PREP_SCOPE_CONFLICT"],[a.result(),b.result()])
        with self.engine.connect() as c:
            self.assertEqual(1,c.execute(sa.select(sa.func.count()).select_from(self.journal.snapshots)).scalar_one())

    def test_corruption_and_missing_never_recover_authority(self):
        with self.assertRaises(ValueError):self.journal.restore(**self.exp)
        self.journal.freeze(self.snap,**self.exp)
        with self.engine.begin() as c:
            c.execute(self.journal.snapshots.update().values(payload="[]"))
        with self.assertRaises(ValueError):self.journal.restore(**self.exp)

