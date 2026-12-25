from copy import deepcopy
import json
from pathlib import Path
import unittest
from trader.compact_core_v4.operational_parity import review_inventory

PATH=Path(__file__).resolve().parents[2]/"docs/compact_core_v4/dual_agent_pr_inventory.json"

class OperationalParityInventory(unittest.TestCase):
    def setUp(self):
        self.data=json.loads(PATH.read_text(encoding="utf-8"))
        self.sha=self.data["snapshot"]["source_sha"]
        self.ids=tuple(self.data["snapshot"]["source_pr_ids"])

    def review(self,data=None,sha=None,ids=None):
        return review_inventory(self.data if data is None else data,
            expected_source_sha=self.sha if sha is None else sha,
            expected_merged_pr_ids=self.ids if ids is None else ids)

    def test_snapshot_counts_and_progress_are_consistent(self):
        report=self.review()
        self.assertEqual(len(self.ids),report.source_pr_count)
        self.assertGreaterEqual(report.source_pr_count,375)
        expected_pending=tuple(r["pr"] for r in self.data["rows"]
                               if r["status"] not in {"PRACTICE_VERIFIED","NOT_APPLICABLE"})
        self.assertEqual(expected_pending,report.outstanding_prs)
        self.assertEqual(not expected_pending,report.coverage_ready)

    def test_missing_duplicate_and_changed_source_fail_closed(self):
        for rows in (self.data["rows"][:-1],self.data["rows"]+[self.data["rows"][-1]],list(reversed(self.data["rows"]))):
            with self.assertRaises(ValueError):self.review({**self.data,"rows":rows})
        with self.assertRaises(ValueError):self.review(sha="1"*40)
        with self.assertRaises(ValueError):self.review(ids=self.ids+(999999,))

    def test_no_release_without_practice_or_reviewed_exclusion(self):
        data=deepcopy(self.data)
        data["rows"][0].update(status="PRACTICE_VERIFIED",evidence="isolated only",v4_pr=999)
        with self.assertRaises(ValueError):self.review(data)
        data["rows"][0].update(status="NOT_APPLICABLE",evidence="")
        with self.assertRaises(ValueError):self.review(data)
        sample=dict(snapshot=dict(source_branch="dual-agent",source_sha=self.sha,
            source_pr_ids=[1,2],merged_pr_count=2),rows=[
            dict(pr=1,title="synthetic relevant",merged_at="synthetic",
                status="PRACTICE_VERIFIED",evidence="synthetic target tests",v4_pr=999,practice_evidence="synthetic scenario evidence"),
            dict(pr=2,title="synthetic nonruntime",merged_at="synthetic",
                status="NOT_APPLICABLE",evidence="synthetic reviewed rationale")])
        self.assertTrue(self.review(sample,ids=(1,2)).coverage_ready)
        sample["rows"][0]["status"]="ISOLATED_VERIFIED"
        self.assertFalse(self.review(sample,ids=(1,2)).coverage_ready)
