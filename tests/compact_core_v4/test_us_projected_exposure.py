"""Pure parity of the cluster clauses in native canonical_order_risk_check."""
import unittest
from datetime import datetime,timezone
from trader.compact_core_v4.us_projected_exposure import parse_projected_exposure,AI_TECH_COMBINED_CLUSTERS


class ProjectionParity(unittest.TestCase):
    def test_native_cluster_cap_and_combined_rules(self):
        now=datetime(2026,12,24,tzinfo=timezone.utc)
        for cluster in ("AI_SEMI","AI_SOFTWARE","HEALTHCARE","MEGA_TECH","ENERGY"):
            for cap in (None,0,80,100,200):
                for ai in (None,0,100,200):
                    state=dict(cluster_exposure={"AI_SEMI":25,"MEGA_TECH":20,"HEALTHCARE":20},
                        cluster_caps_usd={"HEALTHCARE":cap},default_cluster_cap_usd=cap,ai_combined_cap_usd=ai)
                    p=parse_projected_exposure(cluster=cluster,snapshot_at=now,
                        proof=state|dict(complete=True,snapshot_at=now.isoformat(),source_witness="w"))
                    pending={"AI_SEMI":10_000_000,"HEALTHCARE":10_000_000}
                    exp=state["cluster_exposure"]|dict(AI_SEMI=35,HEALTHCARE=30)
                    n=50
                    expected=None
                    if cap is not None and float(exp.get(cluster) or 0)+float(n)>float(cap):
                        expected="projected_cluster_cap_exceeded"
                    elif ai is not None and cluster in AI_TECH_COMBINED_CLUSTERS and sum(float(exp.get(c) or 0) for c in AI_TECH_COMBINED_CLUSTERS)+float(n)>float(ai):
                        expected="projected_ai_tech_combined_cap_exceeded"
                    self.assertEqual(expected,p.block_reason(pending,n*1_000_000))

    def test_missing_or_inexact_projection_fails_closed(self):
        now=datetime.now(timezone.utc)
        proof=dict(complete=True,snapshot_at=now.isoformat(),source_witness="w",cluster_exposure={},
                   cluster_caps_usd={},default_cluster_cap_usd=None,ai_combined_cap_usd=None)
        for change in (dict(complete=False),dict(snapshot_at="stale"),dict(cluster_exposure={"AI_SEMI":float("nan")}),
                dict(cluster_caps_usd={"AI_SEMI":-1}),dict(default_cluster_cap_usd="0.0000001")):
            with self.assertRaises((ValueError,ArithmeticError)):
                parse_projected_exposure(cluster="AI_SEMI",snapshot_at=now,proof=proof|change)
        missing=dict(proof);missing.pop("ai_combined_cap_usd")
        with self.assertRaises(ValueError):parse_projected_exposure(cluster="AI_SEMI",snapshot_at=now,proof=missing)
