"""Exact source generation fault during actual writer-held root proof.
Same candidate product, no timing re-run and no new order authority.
"""
import os,json
from unittest.mock import patch
from trader.compact_core_v4 import tqqq_exit_ledger as ledger
from trader.compact_core_v4.preio_fence import FakeTransport
from test_tqqq_tp1_local_witness_safety_0102 import WitnessSafety,ExpectedFinalFence
class SourceFence(WitnessSafety):
    def tqqq_dispatch(self,p,attempt):
        if attempt!="final":return super().tqqq_dispatch(p,attempt)
        before=self.all_state();root=ledger.first_exit;seen=[]
        def read(*args,**kw):
            result=root(*args,**kw)
            if not seen:
                self.assertEqual("TQQQ_FIRST_EXIT_VERIFIED",result.status)
                self.assertTrue(self.gate.is_current(self.s.owner))
                self.gate.quarantine(self.s.owner)
                self.assertFalse(self.gate.is_current(self.s.owner))
                seen.append(result.digest)
            return result
        fake=FakeTransport()
        with patch.object(ledger,"first_exit",side_effect=read):
            self.assertEqual("FINAL_NATIVE_QUOTE_FENCED",self.runtime.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual(1,len(seen));self.assertEqual([],fake.requests)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual(before,self.all_state())
        journal=[x for x in before[self.g.dispatch_journal.name] if x["attempt_id"]=="final"]
        self.assertEqual(1,len(journal));self.assertEqual("POSSIBLE_SEND",journal[0]["status"])
        print("TQQQ_WITNESS_SOURCE_FENCE "+json.dumps(dict(root_verified=True,local_quote_owner_quarantined=True,
            denied=True,possible_send_retained=True,unchanged=True,fake=0)),flush=True)
        raise ExpectedFinalFence()
    def test_source_fence(self):
        os.environ["TQQQ_FAULT"]="source"
        with self.assertRaises(ExpectedFinalFence):self.exercise_lineage(5,4,False)
