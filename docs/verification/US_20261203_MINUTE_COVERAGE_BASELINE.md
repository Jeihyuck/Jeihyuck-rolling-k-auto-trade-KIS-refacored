# US P0 V5 PR B — completed 1m coverage baseline

- Trade execution remains unchanged: no direct KIS order path, quote substitution, or changed Strategy/Risk Gate.
- PREP admission is held by merged PR #423 (squash SHA `1fae7170bcecad9f18e1c788dafe124b5a7b9dab`).
- Existing `opening_locked_coverage()` used `30 * selected` as its expected count even before 10:00 ET. This over-reported missing bars before the opening window ended.
- The revision now uses an explicit timezone-aware audit instant; the 09:30–09:59 ET period contributes only bars strictly before the current completed-minute boundary.
- 09:30:59 ET: 0 expected; 09:45:12 ET: 15 per selected symbol; 10:00 ET and later: 30 per symbol. Eight members thus have expected 0, 120 and 240, respectively.
- Replayed SQLite may hold later bars; a historical early audit excludes them. Unresolved native conflicts still fail closed in `load_bars()`.
- `OPENING_IN_PROGRESS` is a status distinct from `COMPLETE_FOR_SELECTED`; the latter only becomes possible once all 30 opening minutes have closed.
- No current/actual KIS API timing or WSL service performance has been measured by this patch. The native REST 1m ingest, 8-symbol timeout/rate limiter, durable evidence spool, per-symbol actual entry visits and cross-session uninterrupted monitoring are still pending.

## Evidence gates

1. Current branch-based offline regression for 0/120/240 and one missing bar.
2. Real archived native 1m replay from the target 2026-12-02 or later trade day, without fabricated bars.
3. Live KIS Practice exact completion-lag measurements and per-symbol evaluation timestamps.
4. PR A acceptance and correct same SHA/epoch frozen HOT/WARM reader.
5. Distinguish test `PASS` from deployed `RUNTIME_VERIFIED`.

## CI and stacked-order acceptance

PR #423 was merged first. PR B was rebased onto the resulting exact
`dual-agent` commit `1fae7170bcecad9f18e1c788dafe124b5a7b9dab`,
which already contains the merged session and TP code (#425 / #427).
Only the three Native-1m coverage files are included in this PR;
no second PREP or order path is introduced. Test on this exact combined
HEAD before merge, then treat broker/WSL runtime proof as a separate gate.
