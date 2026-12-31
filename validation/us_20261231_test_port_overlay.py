"""Rebind isolated test-only localhost ports after exact union tree was recorded.

No production module, assertion threshold, or scenario is altered. Applies
only an allowlist of known fixture URLs in disposable detached trees.
"""
import hashlib,os,re,sys
from pathlib import Path
PORT=os.environ["PGPORT"]
assert PORT.isdigit() and 1<=int(PORT)<=65535
paths=(
 "tests/us/test_us_pb1_recovery_hard_stop_20261230.py",
 "tests/us/test_us_atomic_hwm_noop.py",
 "tests/us/test_us_v3_fresh_stage_scope.py",
 "tests/us/test_us_stage4_fresh_health_snapshot_20261231.py",
 "tests/us/test_us_legacy_snapshot_lineage_batch_20261231.py",
 "tests/us/test_us_stage4_completed_claim_replay_20261231.py",
 "tests/us/test_us_20261231_tp_current_proof_pg.py",
 "tests/us/test_us_lifecycle_exact_noop_read.py",
)
for root in map(Path,sys.argv[1:]):
    for name in paths:
        p=root/name
        if not p.is_file(): continue
        old=p.read_bytes()
        new=re.sub(rb"(?<=127\.0\.0\.1:)(?:5432|5543[789]|5544[01])(?=/)",PORT.encode(),old)
        new=re.sub(rb"(?<=localhost:)(?:5432|5543[789]|5544[01])(?=/)",PORT.encode(),new)
        if old!=new:
            p.write_bytes(new)
            print("US_VALIDATION_TEST_PORT_OVERLAY",str(root.name),name,hashlib.sha256(old).hexdigest(),hashlib.sha256(new).hexdigest())
