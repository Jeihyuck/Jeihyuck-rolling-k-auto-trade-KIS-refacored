# US 2026-12-03 runtime failure baseline (P0 V5, Phase 0)

**Branch baseline:** `dual-agent` at `f5b4d343b6bbd5eb8b90e52e9ed3f39e830d749a`  
**Broker/environment:** KIS Practice / US STANDARD  
**Change policy:** no order-side effect; original execution/strategy rules unchanged.

## 1. Evidence that is independently available

Read-only queries against the connected operational PostgreSQL (`public.us_agent_runs` and `public.us_watchlist`) on 2026-12-03:

| 2026-12-02 PREP started (UTC) | Finished (UTC) | DB status | Gate | Error class | Code SHA | Final30 digest prefix |
| --- | --- | --- | --- | --- | --- | --- |
| 13:30:12 | 13:47:55 | ERROR | PREP_LOCK_READBACK_FAILED | ValueError | 33b4e329 | bd560f8b |
| 14:10:14 | 14:18:23 | ERROR | PREP_LOCK_READBACK_FAILED | ValueError | 33b4e329 | cb4f29a6 |
| 14:20:25 | 14:28:39 | ERROR | PREP_LOCK_READBACK_FAILED | ValueError | 33b4e329 | bd560f8b |

- All three runs have `prep_lock_verification=FAILED` and no verified symbol count.
- The result objects report `entry_can_proceed=1` from upstream strategy eligibility, but the completed PREP status is `ERROR`; the strict immutable-lock gate therefore blocks actual standard BUY. Do **not** override this safety gate.
- The last run persisted 30 distinct locked rows in `us_watchlist`. This DB legacy watchlist is **not** a verified HOT4/WARM4 lock.
- Final30 digests differ across successive PREP runs; this is an observed change, **not** evidence that the frozen manifest itself changed.

The archive `nullim-dual-agent-us-logs-20261203-070002.tar.gz`, WSL disk `prep_contract.json`, private `*.prep.json`, native minute SQLite, Scheduler logs, and Code Pin are **not accessible in this execution session**. Do not substitute a constructed PREP fixture for those missing original artifacts.

## 2. Static execution path at the exact source baseline

1. `trader/us/runner/prep_runner.py:709-779` builds a contract, adds run metadata and calls `save_us_prep_contract(contract)`.
2. `trader/us/prep_contract.py:153-155, 522-625` writes JSON via `default=str` to the runtime path, then best-effort signals copies.
3. `trader/us/runner/prep_runner.py:915-933` passes the **pre-save in-memory** dict to `publish_prep_collection_priority` and requires `locked_prep_entry_pairs` readback.
4. `trader/us/entry_timing/opening_observer.py:684-750` records SHA256 of the full in-memory contract using `json.dumps(... allow_nan=False)`.
5. `trader/us/entry_timing/opening_observer.py:1067-1104` reads the JSON contract **from disk**, recomputes that hash, and blocks on mismatch. The typed `PREP_LOCK_CONTRACT_HASH_MISMATCH` diagnosis is in lines 1007-1063.

**Reproducible structural failure:** a PREP contract containing a JSON-supported-by-writer but non-native Python value (e.g., `Path` in nested diagnostic metadata) is written as a string by the existing writer. The PREP lock publisher instead hashes the in-memory object, which can raise `TypeError`. This is a valid before/after regression scenario, but is **not proof** that the December 2 error used this exact field.

**Additional verified code risk:** the canonical JSON write is not atomic, so a concurrent reader could see a partially written contract. The locked manifest writer is atomic, but that does not make the upstream PREP source atomic.

## 3. Root cause and classification

- **Actual PREP reader rejection:** CONFIRMED from PostgreSQL; affected standard new BUY remains fail-closed by design (**EXPECTED safety response**).
- **Exact offending field of 2026-12-02 contract hash:** UNCONFIRMED until native WSL contract, lock file, and original stderr are compared.
- **Serialization/readback inconsistency and non-atomic upstream source:** independently identified implementation weaknesses (**IMPLEMENTATION BUG candidates**); the current PR includes a targeted fix and regression.
- **PREP first-valid reuse, immutable universe, epoch/owner strictness:** requires subsequent live-artifact and end-to-end verification; not complete in this commit.

## 4. Acceptance evidence required before completing PR A

- Run the real PREP process and compare pre-serialization data with primary `runtime/us/watchlist/<day>/prep_contract.json` and private `*.prep.json`.
- Verify HOT4/WARM4 and original `Final30` score/rank/style across PREP recovery, AM and PM; verify single account/epoch and Code Pin.
- Reproduce original `PREP_LOCK_CONTRACT_HASH_MISMATCH` if present, distinguish from any other `PREP_LOCK_*` code.
- Retest existing `tests/us/test_us_20261202_prep_lock_readback.py`, the new full builder→writer→Observer→entry-reader regression, and repository-wide US/KR safety checks.
- Separate `CODE_COMPLETE`, `INTEGRATION_PASS`, `CI_PASS`, `DEPLOYED`, and `RUNTIME_VERIFIED`; do not infer later stages from earlier ones.
