from dataclasses import replace
from datetime import date,datetime,timezone
import unittest
from trader.compact_core_v4.decision_events import Scope,DecisionEvent,EventKind,Lane,route_event
from trader.compact_core_v4.prep_workset import PrepLockEvidence,build_workset

class PrepWorksetContract(unittest.TestCase):
    def setUp(self):
        self.scope=Scope("US","fake",date(2026,12,24),"epoch");self.digest="a"*64
        self.lock=PrepLockEvidence(self.scope,("AMGN","HCA","EW","AAPL"),("MSFT","NVDA","ORCL","TMO"),frozenset(),self.digest,True)
    def build(self,prep):return build_workset(scope=self.scope,pb1_holdings=frozenset({"TMO"}),infinite_holdings=frozenset({"TQQQ"}),verified_position_ownership=True,prep=prep)
    def event(self,symbol,kind):
        at=datetime(2026,12,24,15,tzinfo=timezone.utc)
        return DecisionEvent(self.scope,symbol,kind,"fixture","g",1,at,at)
    def test_underfilled_observation_only_never_enters_buy_lane(self):
        r=self.build(self.lock);self.assertEqual("PREP_OBSERVATION_ONLY",r.prep_state);self.assertEqual(8,len(r.workset.observation_candidates));self.assertEqual(0,len(r.workset.entry_candidates))
        self.assertEqual((),route_event(self.event("AMGN",EventKind.MINUTE_COMPLETED),r.workset))
        self.assertEqual(Lane.INFINITE_PROTECTION,route_event(self.event("TQQQ",EventKind.QUOTE),r.workset)[0].lane)
    def test_any_eligible_subset_no_refill(self):
        lock=replace(self.lock,hot=("AMGN",),warm=("HCA",),entry_candidates=frozenset({"HCA"}))
        r=self.build(lock);self.assertEqual(frozenset({"AMGN","HCA"}),r.workset.observation_candidates)
        self.assertEqual((),route_event(self.event("AMGN",EventKind.MINUTE_COMPLETED),r.workset));self.assertEqual(Lane.ENTRY,route_event(self.event("HCA",EventKind.MINUTE_COMPLETED),r.workset)[0].lane)
    def test_missing_or_invalid_prep_protection_retained(self):
        for lock in (None,replace(self.lock,verified_native_lock=False),replace(self.lock,scope=replace(self.scope,epoch="other")),replace(self.lock,entry_candidates=frozenset({"not_in_lock"})),replace(self.lock,warm=("AMGN",)),replace(self.lock,hot=("TQQQ",)),replace(self.lock,hot=("A","B","C","D","E"))):
            r=self.build(lock);self.assertEqual(frozenset(),r.workset.observation_candidates);self.assertEqual(frozenset(),r.workset.entry_candidates);self.assertEqual(Lane.PB1_PROTECTION,route_event(self.event("TMO",EventKind.QUOTE),r.workset)[0].lane)
    def test_kr_5_5_and_reserved_etf(self):
        scope=replace(self.scope,market="KR");hot=tuple(f"{n:06}" for n in range(1,6));warm=tuple(f"{n:06}" for n in range(6,11));lock=PrepLockEvidence(scope,hot,warm,frozenset(hot),self.digest,True)
        r=build_workset(scope=scope,pb1_holdings=frozenset({"005930"}),infinite_holdings=frozenset({"122630"}),verified_position_ownership=True,prep=lock)
        self.assertEqual(10,len(r.workset.observation_candidates));self.assertEqual(5,len(r.workset.entry_candidates))
        r=build_workset(scope=scope,pb1_holdings=frozenset(),infinite_holdings=frozenset({"122630"}),verified_position_ownership=True,prep=replace(lock,warm=("122630",)))
        self.assertEqual("PREP_MEMBER_INVALID",r.prep_state)
    def test_unknown_ownership_not_assumed_empty(self):
        with self.assertRaises(ValueError):build_workset(scope=self.scope,pb1_holdings=frozenset(),infinite_holdings=frozenset(),verified_position_ownership=False,prep=self.lock)

if __name__ == "__main__":unittest.main()
