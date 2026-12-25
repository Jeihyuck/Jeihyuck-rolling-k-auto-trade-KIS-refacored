"""Read-only source PR inventory gate; not a deployment authorization."""
from dataclasses import dataclass
import re

STATUSES=frozenset({"REVIEW_REQUIRED","GAP","PARTIAL_REVIEW","ISOLATED_VERIFIED",
                    "PRACTICE_VERIFIED","NOT_APPLICABLE"})

@dataclass(frozen=True)
class ParityInventoryReview:
    source_pr_count: int
    outstanding_prs: tuple[int,...]
    isolated_prs: tuple[int,...]
    coverage_ready: bool

def review_inventory(inventory,*,expected_source_sha,expected_merged_pr_ids):
    """Caller supplies independently collected exact source scope.

    A self-consistent stale manifest is not proof of current completeness.
    Only explicit practice evidence or reviewed non-applicability closes
    a row. The result is one read-only acceptance gate, never permission
    to order, merge operations, migrate DB or deploy.
    """
    if type(inventory) is not dict or type(inventory.get("snapshot")) is not dict or type(inventory.get("rows")) is not list:
        raise ValueError("invalid inventory shape")
    snap=inventory["snapshot"]
    if not isinstance(expected_source_sha,str) or not re.fullmatch(r"[0-9a-f]{40}",expected_source_sha):
        raise ValueError("exact source SHA required")
    if snap.get("source_sha")!=expected_source_sha or snap.get("source_branch")!="dual-agent":
        raise ValueError("source scope changed")
    expected=tuple(expected_merged_pr_ids)
    if not expected or any(type(i) is not int or i<1 for i in expected) or tuple(sorted(set(expected)))!=expected:
        raise ValueError("exact unique sorted source PR IDs required")
    if snap.get("source_pr_ids")!=list(expected) or type(snap.get("merged_pr_count")) is not int or snap["merged_pr_count"]!=len(expected):
        raise ValueError("source inventory differs from independent snapshot")
    rows=inventory["rows"]
    if any(type(row) is not dict for row in rows) or tuple(row.get("pr") for row in rows)!=expected:
        raise ValueError("missing, duplicate, unexpected or unordered source PR")
    pending=[];isolated=[]
    for row in rows:
        state=row.get("status");ev=row.get("evidence")
        if state not in STATUSES or not isinstance(row.get("title"),str) or not row["title"] or not isinstance(row.get("merged_at"),str) or not row["merged_at"] or not isinstance(ev,str):
            raise ValueError("invalid review row")
        if state!="REVIEW_REQUIRED" and not ev.strip():raise ValueError("review evidence required")
        if state in {"ISOLATED_VERIFIED","PRACTICE_VERIFIED"}:
            if type(row.get("v4_pr")) is not int or row["v4_pr"]<1:
                raise ValueError("verified target PR missing")
        if state=="PRACTICE_VERIFIED" and (not isinstance(row.get("practice_evidence"),str) or not row["practice_evidence"].strip()):
            raise ValueError("independent practice acceptance evidence missing")
        if state=="ISOLATED_VERIFIED":isolated.append(row["pr"])
        if state not in {"PRACTICE_VERIFIED","NOT_APPLICABLE"}:pending.append(row["pr"])
    return ParityInventoryReview(len(expected),tuple(pending),tuple(isolated),not pending)
