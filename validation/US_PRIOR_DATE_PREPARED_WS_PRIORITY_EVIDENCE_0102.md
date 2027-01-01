# US existing #704 native holding priority: true prior-date first-session prototype — HOLD (validation only)

References: approved compact d232515e7375610fc4e94e9bcbdd788dbb818827, original priority baseline a9065dea/53172479290, first-ever term1 corrected 388e9614/53174021104 (all tests PASS but HOLD as too narrow; evidence f4e241f4f61faafc3c23df300fb400451814f5ca), prior-date registry diagnostic ce06c6ff/53174655648 (9/9; evidence e44906818ac0c926576f2d11ddbec94a1fadfdea). Independent High design and exact source reviews PASS for 7fd3934c and 4240d0b0. Model identifier not exposed; reasoning High requested. This evidence branch is documentation only, not an operating change.

## Actual verified logic and limitations
- Existing durable credential→owner acquire transaction: exact canonical immediate inactive predecessor same raw account/US/epoch/credential, previous term+1, old date strictly earlier, previous generation in existing indexed history, distinct new generation. Optional savepoint bounded by min existing positive vs 75ms/25ms, restoring settings; original acquisition proceeds after optional rollback. Witness remains local/private, exposed only after successful actual original commit/physical fixture open/bound bridge, consumed once. Same-day reconnect, competing successor, cross-epoch, absent/malformed history, uncertain commit/open do not use hint. Old predecessor full token overwritten by replacement; historical older scope cannot be inferred. Durable registry's verified_disconnect caller trust is not real independent KIS closure proof.
- Exact current term/source proof requires current complete balance token and source digest, physical/reverse unique binding and custody, strict qty/orderable/revision/rows SHA, no residual lease; actual source date ET, official window and freshness. Two bounded coherent READ ONLY source+owner+credential snapshots with exact guard, restore original empty pump order if superseded/expired/fenced; no extra native call or writer lock, no subscription enlargement/eviction. Only existing #704 primitive, hint not economic authority. Final snapshot→first physical send is a hint TOCTOU; no claims of live economic currentness, actual operational auth or hard pool-checkout deadline.
- Product only isolated validation: four trader files, no schema/strategy/order authority. Scope PG exact prepared US only, same epoch prior date; generic/KR/SQLite original, active/failed/missing/uncertain skip. No new production caller, no PR or merge/deploy/operating DB/order.
- 7fd exact [53175728048] all 54/54 focus, six jobs PASS. Actual original owner lock acquisition, optional prior read 22012 and 57014 rollback, tighter40ms restoration, commit event pre-DBAPI failure rolls back term1, actual commit followed by OSError active term2 no opening or witness, failed open/bridge retires then next term3 same date no hint, uncertain open retains old lease until verified closure. Actual prior-date fresh source positive; controls same date, competing successor, cross-epoch, malformed/foreign/fingerprint/missing generation, no fresh source, expiry, ET-day clock and source supersession. Existing initial 36 negative controls except two new tighter-source tests.
- 4240 exact [53175991317] all 56/56 focus (prior-date actual20 = source8/lineage4/optional failure8; initial owner36 = source9/physical11/race16), six jobs PASS. Genuine correction of optional READ ONLY source proof to **min existing positive** statement/lock cap, not performance retune; tighter actual source local40/10ms validated at actual read, 57014 or 55P03 fallback no hint/order (50.003/26.313ms startup). Both genuine source/owner/credential DDL before/after, source/clock replacement, bool/rows SHA, unrostered/dedicated retained controls. 
- Actual isolated PG 5 paired alternating old/candidate full lifecycles each n5/10/15 per exact head, all 30/30 economics and source invariants (exact old previous date fixture socket ACK/trade/retire, actual term2 current PREP, authorized n+8, actual unmodified .5s paced subscription sends, all holdings actual HOLD, 8 separately evaluated native-shaped frozen candidate timing/policy, one actual prepared fake BUY qty2 and separate healthy native fake SELL qty10/gross930, ACK and cumulative partial/full application4 evidence and four receipts, duplicate permit and receipt replay zero, cash uncertain, native balance source1, same DML). Fixture clock synthetic market time, actual local perf_counter pacing; timings through startup, all phases and readback excluding prepare. Not live Tick/KIS nor all simultaneous BUYs. Nearest-rank p95=max in n=5 sample. 
- Strict held priority passed all six load comparisons; entire whole mean AND p95 <= old strict gate across all loads **FAILED** both heads. No selective reruns, no threshold waiver. Startup first/all held quote and canonical HOLD ~4s earlier from unchanged pacing and reordered symbols, not whole performance speed. Startup overhead and +10 SQL are observed; whole mixed few-ms regressions and one host-tail improvement are only measured exact sample. This is not daily startup proof (prior same epoch immediately inactive source narrow). No operational acceptance credit.

## Actual paired metrics (ms mean/P95 old→candidate unless counts)

### 7fd n=5, job 164667769483, priority PASS, whole FAIL

| metric | mean old→new | p95 old→new |
|---|---:|---:|
| startup_ms | 5.584→20.073 | 5.998→20.323 |
| first_quote_ms | 4009.890→23.242 | 4010.473→23.708 |
| last_quote_ms | 6010.424→2023.883 | 6011.083→2024.403 |
| first_hold_ms | 4069.398→82.033 | 4073.562→84.868 |
| last_hold_ms | 6030.116→2044.027 | 6030.986→2044.697 |
| whole_ms | 6325.053→6330.899 | 6330.955→6350.343 |
| buy_reserve_to_fake_ms | 88.632→94.147 | 90.416→109.277 |
| healthy_quote_to_fake_ms | 34.427→34.836 | 35.340→36.461 |
| startup_sql | 9.000→19.000 | 9.000→19.000 |
| total_sql | 397.000→407.000 | 397.000→407.000 |

### 7fd n=10, job 164667769441, priority PASS, whole FAIL

| metric | mean old→new | p95 old→new |
|---|---:|---:|
| startup_ms | 5.208→19.552 | 5.705→22.052 |
| first_quote_ms | 4009.343→22.696 | 4010.121→26.121 |
| last_quote_ms | 8510.573→4524.090 | 8511.151→4527.690 |
| first_hold_ms | 4064.652→77.698 | 4065.676→89.192 |
| last_hold_ms | 8532.566→4545.580 | 8540.447→4550.727 |
| whole_ms | 8804.279→8809.005 | 8820.413→8830.812 |
| buy_reserve_to_fake_ms | 87.060→88.019 | 100.112→93.359 |
| healthy_quote_to_fake_ms | 30.335→34.008 | 32.251→42.336 |
| startup_sql | 9.000→19.000 | 9.000→19.000 |
| total_sql | 462.000→472.000 | 462.000→472.000 |

### 7fd n=15, job 164667769587, priority PASS, whole PASS

| metric | mean old→new | p95 old→new |
|---|---:|---:|
| startup_ms | 4.526→18.992 | 4.762→20.379 |
| first_quote_ms | 4008.308→21.437 | 4008.780→23.008 |
| last_quote_ms | 11019.034→7071.513 | 11054.355→7256.419 |
| first_hold_ms | 4060.394→69.372 | 4068.070→72.511 |
| last_hold_ms | 11038.776→7139.631 | 11069.180→7290.017 |
| whole_ms | 11375.873→11334.630 | 11511.300→11493.063 |
| buy_reserve_to_fake_ms | 80.104→79.639 | 83.463→80.993 |
| healthy_quote_to_fake_ms | 70.605→43.378 | 151.130→104.037 |
| startup_sql | 9.000→19.000 | 9.000→19.000 |
| total_sql | 527.000→537.000 | 527.000→537.000 |

### 4240 n=5, job 164668603681, priority PASS, whole FAIL

| metric | mean old→new | p95 old→new |
|---|---:|---:|
| startup_ms | 4.152→17.868 | 4.734→18.633 |
| first_quote_ms | 4007.506→20.124 | 4008.356→21.071 |
| last_quote_ms | 6007.838→2020.552 | 6008.586→2021.527 |
| first_hold_ms | 4054.445→63.136 | 4056.268→64.884 |
| last_hold_ms | 6023.181→2036.191 | 6025.059→2037.842 |
| whole_ms | 6246.791→6253.819 | 6261.705→6263.421 |
| buy_reserve_to_fake_ms | 68.095→73.061 | 72.788→76.108 |
| healthy_quote_to_fake_ms | 25.652→26.183 | 28.395→28.619 |
| startup_sql | 9.000→19.000 | 9.000→19.000 |
| total_sql | 397.000→407.000 | 397.000→407.000 |

### 4240 n=10, job 164668603982, priority PASS, whole PASS

| metric | mean old→new | p95 old→new |
|---|---:|---:|
| startup_ms | 5.772→24.478 | 6.052→28.845 |
| first_quote_ms | 4010.021→27.584 | 4010.455→31.996 |
| last_quote_ms | 8511.177→4528.827 | 8511.647→4533.311 |
| first_hold_ms | 4069.840→87.253 | 4071.218→99.651 |
| last_hold_ms | 8531.053→4548.933 | 8531.639→4554.465 |
| whole_ms | 8840.307→8833.772 | 8869.923→8840.980 |
| buy_reserve_to_fake_ms | 95.494→95.441 | 104.386→98.455 |
| healthy_quote_to_fake_ms | 34.980→35.257 | 40.041→35.911 |
| startup_sql | 9.000→19.000 | 9.000→19.000 |
| total_sql | 462.000→472.000 | 462.000→472.000 |

### 4240 n=15, job 164668603911, priority PASS, whole FAIL

| metric | mean old→new | p95 old→new |
|---|---:|---:|
| startup_ms | 5.988→25.835 | 7.013→26.385 |
| first_quote_ms | 4010.581→28.977 | 4012.063→29.560 |
| last_quote_ms | 11012.611→7030.915 | 11014.169→7031.546 |
| first_hold_ms | 4070.586→88.514 | 4071.548→95.980 |
| last_hold_ms | 11032.552→7051.084 | 11034.247→7052.965 |
| whole_ms | 11344.178→11344.438 | 11349.388→11349.606 |
| buy_reserve_to_fake_ms | 102.290→103.128 | 103.776→104.890 |
| healthy_quote_to_fake_ms | 35.519→33.957 | 36.675→34.554 |
| startup_sql | 9.000→19.000 | 9.000→19.000 |
| total_sql | 527.000→537.000 | 527.000→537.000 |

## Full stock (original complete runner, no selective omission)
7fd full-stock job164667769490 PASS: SQLite758 (730+28 declared skips) 205.232s; PG758 (739+19 declared skips) 326.687s; native wire5/5 0.621s.
4240 full-stock job164668604033 PASS: SQLite758 (730+28 declared skips) 178.604s; PG758 (739+19 declared skips) 318.339s; native wire5/5 .553s.
Both exact hosted overall runs concluded failure due strict full-lifecycle timing: 7fd 5/10 FAIL,15 PASS; latest4240 5/15 FAIL,10 PASS; no product PR and no additional rerun. NO-START for actual operating ownership/auth; no formal acceptance credit.
