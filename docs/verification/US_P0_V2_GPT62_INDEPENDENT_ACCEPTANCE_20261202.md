# US P0 V2.0 — independent GPT-6.2 acceptance brief (2026-12-02)

**Base**: `dual-agent` `e6af4e313c87df6a8a8f8ea922c12bb2c5bc3df6`  
**Proposed combined PR**: [#421](https://github.com/Jeihyuck/Jeihyuck-rolling-k-auto-trade-KIS-refacored/pull/421)  
**Overlapping predecessor PRs**: #417, #418, #419, #420 — DO NOT independently double-merge.  
**Runtime**: KIS **PRACTICE only**. No automated real-world order was made by CI. Review this PR's **latest** head SHA and required workflow results, not the draft parent SHA.

## Explicit implementation and evidence matrix

| Directive | Scope completed in #421 | Verification available | Not yet proven |
|---|---|---|---|
| US-P01 | Canonical CWD-independent PREP/AM/PM lock, same account+epoch; exact HOT4/WARM4 durable tier/source readback; typed fail-closed diagnostics | `test_us_20261202_prep_lock_readback.py`; US415 workflow | Actual Dec 1 original local manifest, deployed WSL lock, specific first historical ValueError |
| US-P02 | No synthetic 1m; independent persisted native OHLCV opening coverage + first persistence P50/P95/P99/over-5s metrics | `test_us415_native_240_opening_bars.py`; WSL readonly acceptance script | Actual KIS 240 native minute observations and <=5s SLA. Serial 7s/symbol existing collector cannot guarantee 8×5s in production |
| US-P03 | `minute_slot` uses immutable PREP and verified completed native bar, **not transient 5s WS READY**; existing serial canonical Tick revalidates owner, current Final30 candidate, original strategy and all risk/broker gates; no dual submitter | `test_us415_minute_canonical_wakeup.py`, `test_us_20261202_minute_to_canonical_entry.py` | Runtime <=10s bar→decision and <=3s READY→order, live 1-minute roundtrip under KIS rate limits |
| US-P04 | Move `SUBMITTED` after all CREATED-only slow checks; recheck exact SUBMITTED account/Attempt, TP, Stage4, tick | `test_us_20261202_submit_state_postgres.py`, `test_us_20261202_submit_state_contract.py`, `test_us_stage4_native_pre_http_fencing_20261023.py`, US419 disposable PostgreSQL workflow | Native KIS practice broker order/ACK/fill post-deploy |
| US-P05 | Original stop claim authority respected, **no bypass** | Existing `test_us_20261123_dhr_verified_forward_persistent_stop.py` | DHR original 11/20 uncertain KIS order outcome. Do NOT free 1-share hold without terminal broker proof |
| US-P06 | TP stage/Claim/quantity/journal pre-HTTP failures now emit distinct safe denial reasons | Existing TP DB & callback tests; entire US harness | Proving actual predicates for six historical TP fences and successful repeat TP1/2/3 KIS execution |
| US-P07 | Existing original BUY/SELL claim and lineage path preserved | Existing full US and four-strategy harness | Exact original source lineage for every historic holding not fully verified |
| US-P08 | Existing Stage4 safety/freshness fence retained | Existing Stage4 lifecycle and native pre-HTTP regression | Root cause/remediation of 13 *actual* stale Stage4 fences and production WSL health |
| US-P09 | Session single-writer, safe timeout/fallback and protective SELL prioritization unchanged | Existing US session/Stage4 tests | Reproducing actual AM 7-tick death and 02h56m gap from original WSL scheduler logs |
| US-P10 | Known pre-HTTP failure codes typed, including TP quote and submitted authority; raw unknown reason not emitted to report | `test_us_20261202_pre_http_diagnostics.py` | Original ICE and PG `pre_http_setup_failed` exact lower-level stack |
| US-P11 | Historic UNCERTAIN reservation not released or auto-retried | Existing account/Claim tests and read-only DB observation | Original-date KIS account/order/fill authoritative clearance |
| US-P12 | Close order-chain report counts exact proven pre-HTTP abort reasons separately from broker-possible contradictions; persisted bars flagged as coverage ≠ latency | `test_us_order_chain_verification_20261103.py`, `daily_report_runner.py` | Actual latest Close reconciliation and real broker fill match |
| US-R01 | No ABBV Swing V3 threshold change | Not a code bug verdict | Replaying ABBV +4.58% peak against exact original owner policy |

## Read-only production PostgreSQL observations — Dec 1 US trading day

- 220 US_STANDARD Attempts `ABANDONED_PRE_SUBMIT` and one `FILLED` in claim join; NOT a count of unique economic orders.
- Immutable `us_order_events`: **82** SELL `BROKER_SUBMIT_STARTED` markers, **81** `BROKER_SUBMIT_ABORTED_PRE_IO` events, one ABBV ACK and filled chain. A STARTED marker is **not proof** of broker HTTP.
- 81 exact pre-I/O abort events (not necessarily 81 independent decisions): 60 `US_ACCOUNT_RESERVATION_FENCED_BEFORE_HTTP`, 13 `US_STAGE4_WRITER_FENCED_BEFORE_HTTP`, 6 `US_TP_STAGE_CLAIM_FENCED_BEFORE_HTTP`, two `pre_http_setup_failed`.
- TP failures: ICE TP1 four, CME TP1 one, U TP1 one. Unknown setup: ICE TP1 one, PG TP3 one.
- **DHR 2026-11-20** US_STANDARD claim `UNCERTAIN` / Attempt `UNRESOLVED`, `target_qty=1`, filled qty unknown, reservation `RESERVED` **1 share**. Original broker order outcome unknown. An earlier four DHR 11/20 economic stop claims were satisfied/filled. KIS terminalization must precede releasing the unknown 1-share reservation.
- Local original 2026-12-01 PREP lock file, actual KIS original-day status, real 240 native bars, WSL deployed SHA and 10s bar-to-decision trace were **not** available through GitHub or the read-only database. These must remain **UNVERIFIED**, never zero, SUCCESS, EXPECTED or brokerage-executed.

## Required GPT-6.2 scrutiny

1. **Code**: inspect source-diff and designated owner US_STANDARD; verify no TQQQ/KR strategy scope contamination; no silent SHADOW cutover; no changed -3%/-6% or TP percentages.
2. **P01**: verify canonical V2 payload checks **both scope digest and trading_epoch_id**, stable final30 digest, member digest, expiry; simulate corrupt/no file, wrong account/date, multiple CWD and absent Observer; no fallback to COLD.
3. **P02/03**: prove all 8×30 completed native 1m bars, real bar→first persist and persist→event→canonical decision timing in the deployed WSL environment. Offline 240 fixtures are parser/DB tests, **not** real-time KIS throughput. Check 7-second serial polling rate-limit constraints. Verify each eligible new minute independently wakes existing single writer without 5s quote-ready gating; no duplicate/forged/stale replay, SELL priority.
4. **P04**: verify real PostgreSQL BEFORE and AFTER `SUBMITTED` strict exact Claim/owner/epoch/Attempt/qty checks, TP current quote threshold after DB transition, Stage4 and Tick rechecks. No optimistic CREATED|SUBMITTED bypass. Ensure unknown-post never repeats.
5. **P05/06/07/11**: trace DHR old attempt to original-date KIS, 1-share hold, actual filled qty; TP1/2/3 ledger exact remainder and stage; original BUY provenance. Keep local error scope quarantined, unrelated trades only when independently safe.
6. **P08/09**: use actual December 1/2 WSL logs and supervisor/task state to reproduce Stage4 13 aborts, AM 7-tick stop, observer continuity; do not infer cause from generic Risk-Off or worker stale alone.
7. **P10/P12**: inspect distinct pre-HTTP reason counters, contradictory event handling and actual broker ACK/fills; do not count `BROKER_SUBMIT_STARTED` as HTTP.
8. **Acceptance**: run all exact-head workflow checks incl. US415, US419 (real disposable PostgreSQL), full US Harness, US Four Strategy, KR US-aligned Entry and TQQQ. Independently confirm merge conflicts with #417-#420 and runtime deployed pin **after** code approved.
9. **Verdicts**: use EXPECTED, IMPLEMENTATION BUG, POLICY REVIEW *only with* per-owner policy inputs, actual execution path, independent broker/DB proof. Distinguish CODE_COMPLETE, UNIT_TEST_VERIFIED, DB_INTEGRATION_VERIFIED, CI_PASS, MERGED, DEPLOYED, RUNTIME_VERIFIED, BROKER_EXECUTION_VERIFIED.

## Strict rollout gate

**DO NOT merge/arm/submit KIS based on a source PR alone.** If exact-head CI passes it proves only offline/isolated-Postgres code behavior. A safe release needs 6.2 independent code review, controlled WSL SHA pin, operational PREP/AM/Afternoon/Close proof, KIS PRACTICE organic order/ACK/fill evidence and original-date unresolved order quarantine. No real-money trading; never fabricate test orders to manufacture an ACK.
