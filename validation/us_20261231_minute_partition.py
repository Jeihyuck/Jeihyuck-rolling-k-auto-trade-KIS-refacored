"""Validation-only parser for new minute ACK partitions.
Old logs retain their original outcomes; absence of new marker is not success,
and old UNCERTAIN rows are never retroactively rewritten or reclassified.
"""
from __future__ import annotations
import ast, json, re, sys
from pathlib import Path
CLASSES={"STRATEGY_EVALUATED","PRE_SEND_BLOCKED","PRE_SEND_DEFERRED","COLLECTED_ONLY","SKIPPED_GUARD","SUBMIT_UNCERTAIN"}
def parse(lines):
    rows=[]; invalid=[]; legacy=[]
    for line in lines:
        if "MINUTE_ACK_PARTITION]" in line:
            match=re.search(r"MINUTE_ACK_PARTITION\]\s+input_members=(\d+)\s+classes=(\{[^\n]+?\})",line)
            if not match:
                invalid.append("malformed marker")
                continue
            try:
                n=int(match[1]); counts=ast.literal_eval(match[2])
                if not isinstance(counts,dict) or set(counts)!=CLASSES or not all(type(v) is int and v>=0 for v in counts.values()) or sum(counts.values())!=n:
                    raise ValueError("partition cardinality/schema")
                rows.append((n,counts))
            except (ValueError,SyntaxError,TypeError):
                invalid.append("invalid partition")
        elif "MINUTE_ACK] outcomes=" in line:
            match=re.search(r"MINUTE_ACK\]\s+outcomes=(\{[^\n]+?\})",line)
            if match:
                try:
                    outcome=ast.literal_eval(match[1])
                    if isinstance(outcome,dict):
                        legacy.append(outcome)
                except (ValueError,SyntaxError):pass
    return {"partition_records":len(rows),"input_members":sum(n for n,c in rows),
            "new_exclusive_counts":{k:sum(c[k] for n,c in rows) for k in sorted(CLASSES)},
            "legacy_marker_records":len(legacy),
            "legacy_original_totals":{k:sum(int(x.get(k,0)) for x in legacy) for k in ("DONE","UNCERTAIN","SAFE_RETRY")},
            "invalid_records":len(invalid),
            "status":"VERIFIED_NEW_PARTITIONS" if rows and not invalid else "NO_NEW_PARTITION_EVIDENCE" if not rows and not invalid else "INVALID_NEW_PARTITIONS"}
if __name__=="__main__":
    path=Path(sys.argv[1]); outcome=parse(path.read_text(errors="replace").splitlines())
    print("US_20261231_MINUTE_PARTITION_VALIDATION="+json.dumps(outcome,sort_keys=True))
    # The same synthetic CI test must emit at least one new proof.
    # For historical logs callers may explicitly request old-evidence mode,
    # which means only absence of new marker is not a test failure.
    allow_old="--allow-old" in sys.argv[2:]
    assert not outcome["invalid_records"] and (outcome["partition_records"] or allow_old),outcome
