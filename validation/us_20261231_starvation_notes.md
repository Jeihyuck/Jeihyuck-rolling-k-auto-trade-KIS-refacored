# Validation-only P0-A follow-up (not operational PR)

Source fixture base: #828 f1595e256e4954b7ba99da6ed732bc119ab7a9e9. This isolated branch contains a patch for the next union pin; do not merge or replace queued exact #828 run. Candidate #811 target b2249e213f54e8f89372c3d90ed355825dc540e9 or later reviewed pin.

## Correct parent harness
Both arms execute the actual production parent dispatch AST, preserving old baseline prior-fence behavior and new candidate current-proof requirement. PREP flags derive from existing fixture PREP result (not forced true). The candidate must not reuse prior proof after dispatch; only positive actual current proof may pass native standard BUY. Prior old #828 zero BUY risk was a harness limitation, not a confirmed production defect.

## Virtual starvation scenarios
Run this exact fixture for 5/10/15 holdings + 8 candidates, both `starvation_ready` and `starvation_writer_loss`. Initial ordinary Tick, then first actual balance request in second Tick advances only the monotonic test clock by 65 seconds. The writer process stays alive; in the fault arm its real disposable PG health row ages 73s mid-call. Market-data quote wall timestamps are still genuine fixture receipt clocks; deadlines unchanged (360s). Report real perf_counter actual PG/fake-broker runtime separately from virtual gap. Normal ready-HOLD case runs a fresh subsequent actual Tick with the same BUY candidate; writer-loss case must not send an order while stale. Duplicate orders forbidden. Do not count missing/unverified callbacks as a valid protective evaluation. Virtual delay is not observed production latency or simulated price/fill evidence.

Suggested exact node selection in existing isolated baseline/candidate detached checkout (same workflow environment and external socket audit):

```bash
for mode in starvation_ready starvation_writer_loss; do
 for rep in 0 1 2 3; do
  for count in 5 10 15; do
   python "$RUNNER_TEMP/u1231_isolate.py" -q -s "validation/us_20261231_native_fixture.py::test_scheduled_native_scope[$mode-$rep-$count]"
  done
 done
done
```

Aggregate JSON markers US_P0_PROTECTION_STARVATION and US_P0_PROTECTION_STARVATION_RECOVERY by arm, scenario, holdings, rep. Report actual wall mean/p50/p95/max, virtual violation count, SQL, actual callback count/qualified count, 8-candidate evaluation, positive risk acceptor/ACK, exact fake native call identities. No operational acceptance should be inferred from fixture alone. No real orders, no production DB, no merge/deployment.

Local verification: fixture AST parsed, actual parent dispatch and child gate AST regressions 3/3, exact SQLite production pending-reconcile fixture 5/5 plus 1 skipped benchmark. Whole PG starvation arm requires existing #828 detached workflow and has not yet been run in this isolated branch.

The fourth comparator actively fails on absent >60-second protection evidence; its virtual injected-delay path is not a real scheduler/operating cadence claim. The prior harness no-BUY result is preserved, not reinterpreted as confirmed product behavior.
