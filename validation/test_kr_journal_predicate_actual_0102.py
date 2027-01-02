"""Actual selected original native callback journal comparison, no guard replacement."""
from unittest.mock import patch
import json,os
from trader.compact_core_v4.decision_events import Lane
from test_kr_active_callback_continuation_0102 import ActiveReadingObservation,MODE
from test_kr_journal_predicate_sql_0102 import old_read,sql_read

class ActiveJournalPredicateObservation(ActiveReadingObservation):
    def setUp(self):
        super().setUp()
        self.journal_comparisons=[]
        original=self.cont.before_cash_dml
        def compare(c,request,identity,symbol,attempt,client,scope,qty):
            # Real original selected call: same connection, writer/cash/
            # custody held by lower reserve. Neither predicate changes authority.
            self.assertTrue(c.in_transaction());self.assertIs(c.engine,self.h.engine)
            p=dict(account=identity.account_id,symbol=symbol,client=client,cycle=identity.lifecycle_id,
                event=request.claim.identity,attempt=attempt,action=identity.action_key)
            old=old_read(c,self.h.g.dispatch_journal,p);new=sql_read(c,p)
            self.assertIs(old,new);self.assertIs(old,MODE=="journal_orphan")
            out=original(c,request,identity,symbol,attempt,client,scope,qty)
            self.journal_comparisons.append((old,new,out))
            return out
        patcher=patch.object(self.cont,"before_cash_dml",side_effect=compare);patcher.start();self.addCleanup(patcher.stop)
    def test_original_actual_journal_comparison(self):
        self.assertIn(MODE,("coherent","journal_orphan"))
        self.test_active_same_callback()
        self.assertEqual([(False,False,True)] if MODE=="coherent" else [(True,True,False)],self.journal_comparisons)
        print("KR_JOURNAL_ACTUAL_COMPARISON "+json.dumps(dict(mode=MODE,holds=self.load,exact=self.journal_comparisons,
            original_guard_retained=True,source_auth=False,runtime_change=False,actual_orders=0),sort_keys=True))
