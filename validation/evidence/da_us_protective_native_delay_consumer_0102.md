# DA #400 / #820 delayed native trade advisory baseline — 2027-01-02 KST

State: diagnostic, no change to DA or Compact-Core runtime; no PR, policy or authority. Exact approved DA 206e2604104f1d5dd9d1e824fb200cf9ad9238f2 and V4 d232515e7375610fc4e94e9bcbdd788dbb818827. Separate from the V4 pre-read clock issue and its held owner/driver dependency (fdee4751); DA physical receiver is already post-read but receipt freshness is not exchange freshness.

## Actual source and boundary
- `trader/marketdata/kis_ws_price.py` e838ccc7, lines 902/908 actual physical recv then handler, 1037–1051 puts parsed trade; line 433 uses local receipt time. Existing #820 source test already proves clock distinction, so no standalone source correction.
- `trader/marketdata/us_ws_collector.py` c1cc484a, lines119–220 normal receipt-age vs optional strict native clock/generation.
- `trader/us/runner/protective_entry_interrupt.py` 54b4a23d, lines172–225 actual bounded hard-stop observer, 262/279 normal single or batch collector, `_fresh_collector_quote` uses local received age. Idle watch also calls same bounded consumer. Snapshot `exit_quote_evidence.asof_epoch` retains receipt, not explicit exchange clock.
- `trader/us/runner/trade_tick_runner.py` 144afebb, lines3660–3676 and 5010–5041 conditional early trend/entry interruption, 5112–5130 canonical evaluation, pending suppression, router; 6220+ optional idle export. Actual running WSL flags unavailable. This is source-reachable under existing conditions, not proof of activation.
- `trader/us/pb1/us_exit_engine.py` 250ba4c1, 1532–1627 optional native coverage proof only retains fallback, and 2124–2134 uses a provided prepared snapshot rather than acquiring a new one. `trader/us/execution/order_router.py` 05997f00, 3675–3950 explicit #812 fresh native TP checks limited to US_PC TP1/2/3. No claim that all hard-stop authority checks have been exercised or that delayed advisory can place a trade.

## Verified isolated reproduction
Validation head abfdd5a7adefb0085be89f846c61cff532622ddf, exact GitHub run 53198312186, job 164739374131, completed SUCCESS. Main marker count 10/10; original #400/#820 existing tests 132 passed, 2 warnings. Actual original parser and native ACK message handler, actual normal and strict collector reply/reader over local mocked IPC seam, actual frozen V3 policy builder and integrity/stop evaluation, actual hard-stop and idle advisory functions. Synthetic source frames/market clock and mock account/IPC, no KIS authentication or external IO. Genuine policy logic, not genuine persisted holding birth. No database, broker route or order.

For both 1 and 2 holdings:
| case | native age s | local age s | normal | strict | actual hard-stop+idle hint |
|---|---:|---:|---|---|---|
| fresh mark93, entry100 | 1 | 0 | true | true | true |
| delayed mark93 | 9 | 0 | true | false | true |
| local stale mark93 | 7 | 6 | false | false | false |
| healthy mark98 | 1 | 0 | true | true | false |
| delayed then genuine newer native mark93 | 9→1 | 0 | true | false→true | true |

Independent healthy NYSE PG remained strict native fresh in two-holding cohort. No changes to frozen holdings, order count0 and auth false. Original 6% hard-stop preserved. Actual source callback may wake/cancel a read-only entry worker on a known delayed native frame; no operating incident or authorized order claim. Strict helper also demands bid/ask and exact generations; switching every consumer to strict is NOT behavior-equivalent and would require separately approved liveness/strategy evidence. Preserve normal fallback on unknown source unless original policy independently requires otherwise. No changes and no readiness credit.

Potential future design only: reject exact cross-checked known stale native clock for the advisory trigger (not blanket unknown/legacy denial), same IPC row/actual identity; preserve all other original consumer/final authority paths and measure whole native path, no additional GET. Must first independently approve policy/source proof, demonstrate genuine complete whole path and avoid suppressing protection intended under unavailable native fields. HOLD.

## Independent review / activation qualification
Independent High reviewer static PASS exact abfdd5a7: source paths actual, one IPC advisory call, strict server+client unchanged, no order/router/submit. Actual CI 53198312186 succeeded as reported. Fake IPC adapter discards only unsupported total_budget kw in legacy test stub; not physical IPC latency.
Exact original WSL script scripts/wsl/us-stage123-paper-defaults.sh blob79c3b20d23599c9375e327e87f188520c4454794 lines18/21/56 authenticated practice TRADE profile defaults early pilot ON but reconciler RESERVATION_ONLY; WORKER explicitly requires US_STAGE4_WRITER_AUTHORIZED=1 and US_PROTECTIVE_STOP_LEDGER_MODE=ENFORCE. run-us-afternoon.sh lines161–165 loads this profile. Actual early trend/entry observer requires _stage4_mode + configured market/collector/interrupt/runtime conditions, idle watch has exact verified fallback branch. The source is present and conditionally reachable, not proof those flags are active on home WSL. No observer correction or product PR without actual active integrated route proof.
