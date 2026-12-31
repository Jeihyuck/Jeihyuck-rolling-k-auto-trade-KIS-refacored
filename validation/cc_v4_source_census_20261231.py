"""Offline audit of frozen independent source census; no operational changes."""
from collections import Counter
from datetime import datetime
import json
from pathlib import Path
import subprocess
import sys
from trader.compact_core_v4.operational_parity import review_inventory

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / "docs/compact_core_v4"
INVENTORY = DOC / "dual_agent_pr_inventory.json"
WITNESS = DOC / "dual_agent_census_20261231.json"

def require(condition, label):
    if not condition:
        raise ValueError(label)

def git(*args):
    return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True, check=True).stdout

def audit():
    data = json.loads(INVENTORY.read_text(encoding="utf-8"))
    evidence = json.loads(WITNESS.read_text(encoding="utf-8"))
    snap = data["snapshot"]
    records = evidence["rest_merged_records"]
    source = evidence["source_head_before"]
    cutoff = datetime.fromisoformat(evidence["cutoff"].replace("Z", "+00:00"))
    prior = json.loads(git("show", evidence["previous_compact_commit"] + ":docs/compact_core_v4/dual_agent_pr_inventory.json"))
    frozen = evidence["previous_frozen_census"]
    require(frozen == snap["previous_frozen_census"] and frozen["commit"] == "43c5ce06b7fbe340b8fbdf7647f7a20a32b6c39f", "frozen prior witness")
    previous = json.loads(git("show", frozen["commit"] + ":docs/compact_core_v4/dual_agent_pr_inventory.json"))
    previous_witness = json.loads(git("show", frozen["commit"] + ":docs/compact_core_v4/dual_agent_census_20261231.json"))
    require(previous_witness["source_head_before"] == frozen["source_head"] and previous_witness["cutoff"] == frozen["cutoff"] and len(previous_witness["rest_merged_records"]) == frozen["merged_count"] == 455, "frozen prior census")
    ids = tuple(r["pr"] for r in records)
    require(source == evidence["source_head_after"] == "206e2604104f1d5dd9d1e824fb200cf9ad9238f2", "source head")
    require(evidence["source_branch"] == "dual-agent" and evidence["repository"] == snap["repository"], "source scope")
    require(sum(evidence["rest_closed_page_sizes"]) == evidence["rest_closed_count"] == 488 and evidence["rest_closed_unmerged_count"] == 32, "closed pages")
    require(evidence["independent_search_incomplete"] is False and evidence["independent_search_count"] == len(ids) == 456, "search count")
    require(ids == tuple(sorted(set(ids))) == tuple(evidence["independent_search_ids"]), "independent exact ID equality")
    require(snap["checked_at"] == evidence["cutoff"], "cutoff")
    require(snap["unmerged_examples_at_cutoff"] == evidence["unmerged_examples_at_cutoff"] == [830,844,863,864] and all(i not in ids for i in [830,844,863,864]), "pending source excluded")
    old = {r["pr"]:r for r in prior["rows"]}
    actual = {r["pr"]:r for r in data["rows"]}
    previous_rows = {r["pr"]:r for r in previous["rows"]}
    allowed_review_updates={824,831}
    additions=evidence["partial_review_additions"]
    require(set(additions["changed_ids"])==allowed_review_updates and additions["source_metadata_changed"] is False
        and additions["practice_verified"] is False and additions["formal_acceptance_credit"] is False, "partial source evidence only")
    require(len(previous_rows) == 455 and {k for k,v in previous_rows.items() if actual.get(k)!=v} == allowed_review_updates
        and all(actual[k]["title"]==previous_rows[k]["title"] and actual[k]["merged_at"]==previous_rows[k]["merged_at"]
            and previous_rows[k]["status"]=="REVIEW_REQUIRED" and previous_rows[k]["evidence"]=="" for k in allowed_review_updates)
        and set(actual) - set(previous_rows) == {811}, "previous frozen rows changed outside exact partial updates")
    require({r["pr"]:r for r in additions["original_rows"]} == {k:previous_rows[k] for k in allowed_review_updates}, "original partial rows preserved")
    registration = additions["registered_draft_evidence"]
    require(registration["prior_exact_review"] == "57dc4a8a9aec58a4da8c1a8d99f9f0e9bf5d0fd4"
        and registration["approved_compact_base"] == "d232515e7375610fc4e94e9bcbdd788dbb818827"
        and registration["merged"] is False and registration["practice_verified"] is False
        and registration["formal_acceptance_credit"] is False, "registered drafts only")
    recent = json.loads(git("show", registration["prior_exact_review"] + ":docs/compact_core_v4/dual_agent_pr_inventory.json"))
    recent_rows = {r["pr"]:r for r in recent["rows"]}
    require({k for k,v in recent_rows.items() if actual[k]!=v} == allowed_review_updates
        and {r["pr"]:r for r in registration["prior_rows"]} == {k:recent_rows[k] for k in allowed_review_updates}
        and all({a:b for a,b in actual[k].items() if a!="evidence"} ==
                {a:b for a,b in recent_rows[k].items() if a!="evidence"} for k in allowed_review_updates), "prior partial draft evidence only")
    require([(r["source_pr"],r["draft_pr"],r["head"],r["run"],r["postgres_pass"],r["postgres_skipped"],r["sqlite_pass"],r["sqlite_skipped"])
             for r in registration["registrations"]] ==
            [(824,870,"c01f10d6f89c49b8fcfd09f7619cc810d49da88c",53001072436,743,22,734,31),
             (831,869,"30316da86217bf83988391af709f9d3b671829e4",53001148224,739,19,730,28)], "actual draft registration witness")
    require(all(("Draft #"+str(r["draft_pr"])) in actual[r["source_pr"]]["evidence"] for r in registration["registrations"]), "draft evidence link")
    supplement=additions["supplement_draft"]
    require((supplement["prior_exact_review"],supplement["source_pr"],supplement["draft_pr"],supplement["head"],supplement["base"],supplement["run"])==
        ("5a65ae71ff51fb13574da3d99f3bca88ae6caae1",831,871,"90603db53ae3bd859e672abe755f86847b7cc136",
         "30316da86217bf83988391af709f9d3b671829e4",53005572350)
        and supplement["default_enabled"] is False and supplement["merged"] is False
        and supplement["practice_verified"] is False and supplement["formal_acceptance_credit"] is False, "dependent supplemental draft only")
    prior_draft=json.loads(git("show",supplement["prior_exact_review"]+":docs/compact_core_v4/dual_agent_pr_inventory.json"))
    prior_draft_rows={row["pr"]:row for row in prior_draft["rows"]}
    require({k for k,v in prior_draft_rows.items() if actual[k]!=v}=={831}
        and supplement["prior_row"]==prior_draft_rows[831]
        and {k:v for k,v in actual[831].items() if k!="evidence"}=={k:v for k,v in prior_draft_rows[831].items() if k!="evidence"}
        and "Dependent Draft #871" in actual[831]["evidence"], "only one supplemental partial row evidence")
    require(all(r in records for r in previous_witness["rest_merged_records"]), "previous source metadata changed")
    require(len(old) == 375 and all(actual.get(k) == v for k,v in old.items()), "previous rows changed")
    new = tuple(i for i in ids if i not in old)
    require(len(new) == 81 and new == tuple(evidence["new_source_pr_ids"]) == tuple(snap["new_source_pr_ids_since_previous"]), "new sources")
    require(tuple(sorted(i for group in evidence["review_buckets"].values() for i in group)) == new, "bucket coverage")
    for record in records:
        row = actual[record["pr"]]
        require(row["title"] == record["title"] and row["merged_at"] == record["merged_at"], "source row metadata")
        require(datetime.fromisoformat(record["merged_at"].replace("Z", "+00:00")) <= cutoff, "source after cutoff")
        if record["pr"] in new:
            require("v4_pr" not in row and "practice_evidence" not in row, "new evidence inflated")
            if record["pr"] == 811:
                require(row["status"] == "PARTIAL_REVIEW" and row["evidence"].startswith("PARTIAL only: #822 is merged") and "automatic observer remains" in row["evidence"] and record["merge_commit_sha"] == source, "legacy observer partial only")
            elif record["pr"] in allowed_review_updates:
                require(row["status"]=="PARTIAL_REVIEW" and row["evidence"].startswith("PARTIAL only: DA #"+str(record["pr"])) and "no practice or acceptance credit" in row["evidence"], "new source mapping remains partial")
            else:
                require(row["status"] == "REVIEW_REQUIRED" and row["evidence"] == "", "new evidence inflated")
            bucket = row["review_bucket"]
            require(record["pr"] in evidence["review_buckets"][bucket] and row["candidate_review_prs"] == evidence["candidate_review_hints"][bucket], "review hint")
    update = evidence["review_evidence_update"]
    require(update["source_pr"] == 811 and update["status"] == "PARTIAL_REVIEW" and update["observer_draft_pr"] == 868 and update["observer_exact_head"] == "937c6c8064a2d7229b9a8aa821bcca9755f887b6" and update["practice_verified"] is False and update["formal_acceptance_credit"] is False and update["operating_adapter_verified"] is False, "later partial source evidence only")
    report = review_inventory(data, expected_source_sha=source, expected_merged_pr_ids=tuple(evidence["independent_search_ids"]))
    counts = dict(Counter(r["status"] for r in data["rows"]))
    require(counts == {"REVIEW_REQUIRED":421, "PARTIAL_REVIEW":33, "ISOLATED_VERIFIED":2}, "status totals")
    require(report.source_pr_count == 456 and report.outstanding_prs == ids and len(report.isolated_prs) == 2 and not report.coverage_ready, "coverage gate")
    # Source ancestry is independent of this candidate branch's own commit history.
    missing = []
    for record in records:
        sha = record["merge_commit_sha"]
        result = subprocess.run(["git", "merge-base", "--is-ancestor", sha, source], cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        if result.returncode:
            missing.append((record["pr"], sha, result.returncode))
    print("SOURCE_CENSUS", {"count": len(ids), "added": len(new), "ancestry": len(ids)-len(missing), "unproven": missing, "statuses": counts, "outstanding": len(report.outstanding_prs), "coverage_ready": report.coverage_ready})
    known = evidence["ancestry_audit"]
    expected = [(r["pr"], r["merge_commit_sha"]) for r in known["unresolved"]]
    require([(pr, sha) for pr, sha, _ in missing] == expected, "unexpected source ancestry discrepancy")
    require(known["complete"] is False and known["proven_count"] == len(ids)-len(missing) == 452, "ancestry truth")
    require(all(r["github_compare"]["status"] == "diverged" for r in known["unresolved"]), "independent compare evidence")
    require(all(rc == 1 or (pr == 49 and rc == 128) for pr, _, rc in missing), "unexpected ancestry execution error")
    require(snap["source_ancestry_complete"] is False and snap["source_ancestry_proven_count"] == known["proven_count"] and snap["source_ancestry_unproven_ids"] == [pr for pr, _ in expected], "inventory ancestry status")
    equivalent = known["unresolved"][0]["original_pr_head_comparison"]
    require(equivalent["head"] == "9395f40e8524cc97f88e4bf7627705d72ab3f2ba" and equivalent["head_tree"] == equivalent["merge_tree"] == "bae4b1c96f9a3f3ec5ccafa083ec56a5b04ebfee" and equivalent["status"] == "ahead" and equivalent["behind_by"] == 0, "PR49 independent tree witness")
    git("merge-base", "--is-ancestor", equivalent["head"], source)
    require(git("rev-parse", equivalent["head"] + "^{tree}").strip() == equivalent["merge_tree"], "PR49 actual original tree")
    require(known["historical_tree_lineage_proven_count"] == 453 and known["original_tree_lineage_unresolved_ids"] == [109,113,115] and all(r["original_pr_head_comparison"]["status"] == "diverged" for r in known["unresolved"][1:]), "unresolved original heads")
    print("HISTORICAL_EQUIVALENT_TREE_LINEAGE", 453, "unresolved", [109,113,115])
    print("SOURCE_CENSUS_ANCESTRY_COMPLETE", not missing)
    if "--require-complete-ancestry" in sys.argv and missing:
        print("STRICT_SOURCE_ANCESTRY_BLOCKED", expected)
        return 3
    return 0

if __name__ == "__main__":
    raise SystemExit(audit())
