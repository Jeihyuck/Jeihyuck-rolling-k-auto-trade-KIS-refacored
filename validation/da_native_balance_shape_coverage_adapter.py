"""Stock coverage semantic controls with actual native producer fixture only."""
import os,unittest
from pathlib import Path
from tests.us import test_us_protection_coverage_20261230 as stock
p=Path(os.environ["GITHUB_WORKSPACE"])/"validation/da_native_balance_shape_candidate.py"
text=p.read_text();anchor="\nfor name,val in "
assert text.count(anchor)==1
ns={};exec(compile(text.split(anchor)[0],str(p), "exec"),ns)
def native(rows,*,duplicate=False,cross=False,conflict=False):
    rr=[ns["row"](p["symbol"],"NASD",str(p["qty"]),str(p["qty"])) for p in rows]
    if duplicate:rr.append(dict(rr[0]))
    if conflict:rr[-1]["ovrs_cblc_qty"]="11"
    plan={v:[ns["body"]([])] for v in ns["VENUES"]};plan["NASD"]=[ns["body"](rr)]
    if cross:plan["NYSE"]=[ns["body"]([ns["row"]("AAA","NYSE","2","2")])]
    _,normalized,_,_,calls=ns["read"](ns["client"](),plan)
    assert len(calls)==3
    return normalized
def actual_duplicate_and_distinct(self):
    self.assertEqual(self.bo.native_quantities(native(self.rows,duplicate=True))["AAA"],10)
    self.assertIsNone(self.bo.native_quantities(native(self.rows,duplicate=True,conflict=True)))
    self.assertEqual(self.bo.native_quantities(native(self.rows,cross=True))["AAA"],12)
stock.NativeCoverageProof.native=staticmethod(native)
stock.NativeCoverageProof.test_original_venue_duplicate_and_distinct_custody_math=actual_duplicate_and_distinct
suite=unittest.defaultTestLoader.loadTestsFromTestCase(stock.NativeCoverageProof)
result=unittest.TextTestRunner(verbosity=2).run(suite)
assert result.wasSuccessful() and result.testsRun==7,(result.testsRun,result.failures,result.errors)
print("DA_BALANCE_ORIGINAL_NATIVE_COVERAGE_ADAPTED",result.testsRun,flush=True)
