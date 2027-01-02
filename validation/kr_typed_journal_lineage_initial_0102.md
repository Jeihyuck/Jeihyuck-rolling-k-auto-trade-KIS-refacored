# Typed original KR journal lineage: initial result (validation only)

Exact isolated run [53278505903](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/actions/runs/53278505903) at `3df4756f9327664e103996e86033d182eda3a9a7`, source `3f92e3e6803e0dc30be115401c238e0d70abc994`: **7/17 PASS, 10/17 FAIL**. Seven original default single-method controls passed; all nine selected native current cases and pure DDL case failed with SQLAlchemy `NotImplementedError` from `CompoundSelect.scalar_subquery()` of grouped limited UNION inside `sa.exists`. Pure job164995565178 shows exact traceback at diagnostic L97. No typed selected continuation, bounded execution or new source authority proven. All raw cases preserved. Subsequent isolated correction only wraps UNION in derived table before outer EXISTS; no original default rerun, no production, PR or operating actions.

- 164995565178 isolated-ddl-legacy-debt: failure
- 164995565429 actual-typed-current (5, rollback): failure
- 164995565483 original-default-stock (test_us_missing_partial_future_correction_remain_unverified): success
- 164995565492 original-default-stock (test_us_original_source_owned_entry_and_protection): success
- 164995565584 original-default-stock (test_kr_missing_partial_future_correction_remain_unverified): success
- 164995565598 original-default-stock (test_kr_original_source_owned_entry_and_protection): success
- 164995565601 actual-typed-current (10, coherent): failure
- 164995565605 original-default-stock (test_eight_sources_one_blocked_native_protection_and_valid_buy): success
- 164995565628 original-default-stock (test_eight_sources_unproved_older_head_remains_visible_and_fenced): success
- 164995565648 actual-typed-current (5, journal_orphan): failure
- 164995565681 actual-typed-current (15, coherent): failure
- 164995565694 actual-typed-current (15, journal_orphan): failure
- 164995565697 actual-typed-current (10, journal_orphan): failure
- 164995565706 actual-typed-current (5, legacy_malformed): failure
- 164995565725 actual-typed-current (5, coherent): failure
- 164995565765 original-default-stock (test_owned_kr_dedicated_kodex_lane_hold_and_sell_or_add): success
- 164995565801 actual-typed-current (5, mutation): failure
