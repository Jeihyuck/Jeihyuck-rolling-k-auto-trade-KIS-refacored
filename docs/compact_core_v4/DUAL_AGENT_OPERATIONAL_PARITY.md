# Dual-Agent operational parity before replacement

Source scope: all merged pull requests targeting `dual-agent` through the
2026-12-25 audited source head. The JSON contains 375 source PRs, including
feature work, diagnostics and incident fixes; these are not 375 known defects.
Open/closed-unmerged PRs are not applied source behavior. #531 in particular
requires a separate source merge/operational decision.

## Workflow
1. Compare the GitHub source head and all merged PR IDs with the frozen inventory
   each development cycle; append new merged IDs and update the snapshot.
   Do not infer completeness from the inventory alone.
2. Review every source PR (source changes, configuration, tests, original incident
   witness). Map its behavior to the new V4 module or exact port. Explicitly
   justify non-applicable changes; no blanket exclusion.
3. Prioritize protection gaps, order ACK/fill/custody, API admission, data
   fidelity, collector lifecycle, PREP, session/close, and actual latency.
   Add regression tests with original-equivalent inputs and unchanged strategy.
4. Mark isolated success only after the specified target PR and exact CI are
   verified. Integrated practice verification is a separate gate. Only
   `PRACTICE_VERIFIED` or justified `NOT_APPLICABLE` closes an applicable row.
5. Before replacement, independently supply the current source SHA and merged
   PR IDs to `review_inventory`. Missing, duplicate, stale, unreviewed or
   isolated-only records cannot yield readiness. This is one acceptance gate,
   not the full V4 contract, deployment approval or trading authorization.

A new operating defect is not finished on the V4 side simply because it is
fixed in Dual-Agent. Link source PR → independent V4 PR → regression evidence
→ practice replay. Keep the existing live strategy, account constraints,
ownership, duplicate-order protections and rollback available.

The initial inventory explicitly leaves unknown rows outstanding. #530 is
isolated-verified by #544; #535, WebSocket lifecycle and KR settlement/circuit
parity remain follow-ups. No actual production/DB/order changes.

## US ATR source prevention
#544 fixes Decimal normalization; #546 requires positive native ATR proof at
verified entry. The shared native daily formula and completed-session producer
then derive a frozen pool from explicit scoped source rows, rather than taking
ATR from caller candidate fields. A missing, stale, duplicate, wrong-symbol,
wrong-source or invalid bar cannot manufacture a positive candidate. Verified
observation and protection remain independent. The 15-session calendar/source
attestation is still an input requiring authentication by the future native
PREP reader; native selection and persistent restart proof are outstanding.
This is PARTIAL_REVIEW, not a practice-verified #535 replacement.
