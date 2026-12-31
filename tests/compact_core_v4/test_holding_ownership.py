from dataclasses import replace
from datetime import date
import unittest
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings,build_verified_workset
from trader.compact_core_v4.prep_workset import build_workset

class HoldingOwnershipContract(unittest.TestCase):
    def setUp(self):self.scope=Scope("KR","fake",date(2026,12,24),"epoch")
    def check(self,b,l,**kw):return verify_holdings(**(dict(scope=self.scope,broker_rows=tuple(b),ledger_rows=tuple(l),broker_snapshot_complete=True,ledger_scope_verified=True)|kw))
    def test_eight_pb1_holdings_and_dedicated_kodex_not_double_counted(self):
        b=[BrokerHolding(self.scope,f"{i:06}",10,9) for i in range(1,9)]
        l=[OwnershipWitness(self.scope,r.symbol,"PB1",f"c{i}",10) for i,r in enumerate(b)]
        b.append(BrokerHolding(self.scope,"122630",66,66));l.extend([OwnershipWitness(self.scope,"122630","KR_INFINITE","dedicated",66),OwnershipWitness(self.scope,"122630","PB1","mirror",66,"dedicated",True)])
        proof=self.check(b,l);self.assertTrue(proof.account_proven);self.assertEqual(8,len(proof.pb1_symbols));self.assertEqual(frozenset({"122630"}),proof.infinite_symbols);self.assertEqual(66,proof.proven[-1].quantity);self.assertEqual((),proof.blocked)
    def test_unproven_mirror_only_blocks_affected_symbol(self):
        b=[BrokerHolding(self.scope,"122630",66,66),BrokerHolding(self.scope,"005930",10,10)]
        l=[OwnershipWitness(self.scope,"122630","KR_INFINITE","dedicated",66),OwnershipWitness(self.scope,"122630","PB1","mirror",66,"dedicated",False),OwnershipWitness(self.scope,"005930","PB1","other",10)]
        p=self.check(b,l);self.assertEqual((("122630","UNPROVEN_OWNERSHIP_MIRROR"),),p.blocked);self.assertEqual(frozenset({"005930"}),p.pb1_symbols)
        r=build_verified_workset(p,None)
        self.assertEqual(frozenset({"005930"}),r.prep_result.workset.pb1_holdings)
        self.assertEqual(p.blocked,r.holding_proof.blocked)
    def test_mismatch_duplicate_unknown_not_assumed_empty(self):
        b=[BrokerHolding(self.scope,"005930",10,10),BrokerHolding(self.scope,"005930",10,10),BrokerHolding(self.scope,"009999",8,8)]
        l=[OwnershipWitness(self.scope,"005930","PB1","a",10),OwnershipWitness(self.scope,"009999","PB1","b",7),OwnershipWitness(self.scope,"001234","PB1","c",5)]
        p=self.check(b,l);self.assertEqual((),p.proven);self.assertEqual({"DUPLICATE_PHYSICAL_ROWS","BROKER_LEDGER_QUANTITY_MISMATCH","LEDGER_WITHOUT_BROKER_HOLDING"},{why for _,why in p.blocked})
    def test_incomplete_page_or_foreign_scope_global_unknown(self):
        b=[BrokerHolding(self.scope,"005930",10,10)];l=[OwnershipWitness(self.scope,"005930","PB1","a",10)]
        self.assertFalse(self.check(b,l,broker_snapshot_complete=False).account_proven)
        self.assertFalse(self.check(b,[replace(l[0],scope=replace(self.scope,epoch="other"))]).account_proven)
    def test_us_tqqq_is_dedicated_and_standard_symbols_separate(self):
        scope=replace(self.scope,market="US");b=[BrokerHolding(scope,"TQQQ",29,20),BrokerHolding(scope,"TMO",10,9)]
        l=[OwnershipWitness(scope,"TQQQ","TQQQ_INFINITE","cycle",29),OwnershipWitness(scope,"TMO","US_STANDARD","other",10)]
        p=self.check(b,l,scope=scope);self.assertEqual(frozenset({"TQQQ"}),p.infinite_symbols);self.assertEqual(frozenset({"TMO"}),p.pb1_symbols)
        self.assertEqual(20,next(r.orderable for r in p.proven if r.symbol=="TQQQ"))
        p=self.check(b,[replace(l[0],owner="US_STANDARD"),l[1]],scope=scope);self.assertEqual((),tuple(p.infinite_symbols));self.assertEqual(("TQQQ","OWNER_OR_LIFECYCLE_UNPROVEN"),p.blocked[0])

if __name__ == "__main__":unittest.main()
