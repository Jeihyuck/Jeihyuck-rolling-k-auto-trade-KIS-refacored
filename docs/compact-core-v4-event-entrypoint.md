# V4 S04/S05: bounded first independent architecture slice

`trader.compact_core_v4.decision_events.plan_replay` is a deterministic, read-only integration entry point for a finite event sequence and immutable market/account/date/epoch workset. It produces separate PB1 protection, Infinite protection, and entry-evaluation lanes. It never executes strategy evaluators or order paths. Quote and completed-minute routing are deliberately distinct, and observation-only candidates gain no permission to buy. Existing policy guards are not replaced.

Offline verification:

```sh
python -m unittest discover -s tests/compact_core_v4 -v
```

Fixtures are synthetic. The target operating regressions are US TQQQ waiting on PB1 work and KR protection waiting on unrelated entry work, but this slice does not establish actual latency reduction. Next: shared native data adapter, independent consumer scheduling with durable deduplication, native rule parity, then one account-level gateway and atomic settlement on isolated PostgreSQL/fake HTTP. No runtime imports of this package are added, no KIS, production DB, trade workflow or scheduler access. Roll back by reverting the isolated PR (no runtime migration).
