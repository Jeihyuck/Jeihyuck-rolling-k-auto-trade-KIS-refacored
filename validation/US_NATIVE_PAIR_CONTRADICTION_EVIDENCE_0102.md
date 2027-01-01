# US native pair provenance contradiction (#695/#820) — isolated safety correction HOLD

Approved current compact-core d232515e7375610fc4e94e9bcbdd788dbb818827; original Dual-Agent 206e2604104f1d5dd9d1e824fb200cf9ad9238f2. Existing #695 honest wrong-exchange pair fence and #820 native clocks preserved. Exact independent High baseline/static design and both candidate source reviews PASS; actual model ID not exposed. Synthetic raw native-shaped frames, actual original parser/collector and isolated V4 ACK/bridge/gateway/fake/receipt, **not original KIS raw incident, authentication or operating evidence**. No real HTTP/orders/DB/deployment/merge, no new strategy or authority.

## Actual baseline f64c70c0 / 53176909660 (4/4 CI)
- Original DA single, legacy+strict batch actual collector paths via original mock IPC→_reply and actual _handle_message: nine explicit cases and unchanged original9/9. Helper, plain legacy, coherent prefixes both accepted; honest wrong NYSE rejected. Both legacy field0 prefix-only DNAS / full DNASREGN with field1 DNYSREGN incorrectly prove NASDAQ/REGN with complete valid local+KST clock and generation. Full first REGN vs second ZZZZ leaves requested REGN absent (not global deny, proved later).
- Current V4 actual 6/6 5/10/15+frozen8 two raw conflicting variants: wrong honest venue and wrong ticker denied, both explicit contradiction forms accepted as native current quote. HELD00 queued and actual HOLD, AMGN fresh cached candidate source→8 actual original timing/policy evaluation, actual fake BUY2 gross201.02 and independent healthy native sibling SELL10 gross930, ACK+partial/full/four evidence and four receipts, duplicate0 cash uncertain. Actual one BUY+one SELL, not eight physical orders. Local simulated market clocks and actual .5s pacer. Existing source consumer does not retain independently authenticated listing venues in frozen PREP or holdings. No claim full live source/route authority.

## Narrow shared code correction, separate heads
V4 b6fc6198ec77e0dccf1dfa84426747075e1dbe4a / 53177524953 (sole trader/compact_core_v4/native_ws_trade.py delta); DA 4e1b492eb97be8f8c3504c2f1c97a99b8ce9d75a / 53177618040 (sole trader/marketdata/kis_ws_price.py delta). Inserted same byte-identical rejection-only legacy block before price/clock parsing. Normalize first for recognition only; if recognized first prefix and explicit recognized second prefix+suffixed symbol disagree, reject; first full ticker must match existing normalized second ticker. Preserve ordinary helper, trailing layout, plain ticker (bare prefix with no suffix left to existing semantics), coherent pair, original unknown-first fallback and clock/price/routing. No new acceptance, no cache invalidation or new current evidence. Unknown malformed formats outside recognized pairs remain original behavior.
- DA actual focused 28/28 old/new: 18 original single/normal/strict cases,4 simultaneous NASDAQ REGN/ZZZZ + NYSE PG dual bundle cases both orderings (old false second ticker & false venue overwrite, new exact prior dict unchanged; healthy PG103 and genuine coherent104/105),6 noncanonical first dnas/space old accepted second NYSE, candidate denied and same later genuine104. All original selected broader25/25.
- V4 six adverse 5/10/15+8 actual all contradictory rows rejected (three per target), no target HOLD/no candidate quote; genuine fresh candidate still existing #832 denies until actual coherent target HOLD; actual current full BUY/SELL after valid proof, all independent healthy economics, cash uncertainty, duplicate0. Dual 4 per load old/new across actual NASDAQ/NYSE/AMEX approved ACKs, same-width mixed bundles both orderings, old false AAPL/AMEXX and new preserves exact prior quote while IBM progresses and genuine coherent all recover; existing wrong ticker/noncanonical raw first ingress deny retained. All30 clean paired same input SQL/DML/econ invariants. 
- DA performance is actual parser + synthetic in-process collector request/reply seam, not actual native socket/order or whole Tick. Existing exact #821 native strict collector PG protective intent fixture and actual strict raw wire IPC are distinct tests; explicitly no order created in PG fixture, not same-case actual final native callback with conflict. DA full native order integration remains unresolved independently of timings. V4 full fixture real local paced through holdings+8 actual entry timing/policy and actual one BUY/one SELL with final economics, not all live decision paths. All predeclared mean/p95 (5 measured pairs=>max) strict nonregression failures preserved; neither is ready. No selective rerun or threshold waiver, no new PR or adoption. Safety benefit proven only for tested scope. 

### DA n=5 job 164673759763, strict PASS
| metric | mean old→new | p95 old→new | strict |
|---|---:|---:|---|
| wall_ms | 212.088→211.601 | 223.481→216.589 | PASS |
| cpu_ms | 212.077→211.597 | 223.466→216.573 | PASS |

### DA n=10 job 164673760060, strict PASS
| metric | mean old→new | p95 old→new | strict |
|---|---:|---:|---|
| wall_ms | 436.781→436.768 | 453.868→440.351 | PASS |
| cpu_ms | 436.751→436.747 | 453.831→440.327 | PASS |

### DA n=15 job 164673760259, strict FAIL
| metric | mean old→new | p95 old→new | strict |
|---|---:|---:|---|
| wall_ms | 265.290→262.706 | 267.545→270.293 | FAIL |
| cpu_ms | 265.279→262.699 | 267.532→270.291 | FAIL |

### V4 n=5 job 164673461095, strict FAIL
| metric | mean old→new | p95 old→new | strict |
|---|---:|---:|---|
| whole_ms | 6221.948→6246.348 | 6279.888→6282.873 | FAIL |
| buy_reserve_to_fake_ms | 55.967→60.050 | 57.330→65.386 | FAIL |
| healthy_quote_to_fake_ms | 23.623→26.464 | 32.489→33.432 | FAIL |
| first_hold_ms | 4052.870→4051.430 | 4057.514→4058.775 | FAIL |
| last_hold_ms | 6033.735→6022.100 | 6077.652→6023.709 | PASS |

### V4 n=10 job 164673460858, strict FAIL
| metric | mean old→new | p95 old→new | strict |
|---|---:|---:|---|
| whole_ms | 8764.538→8761.277 | 8769.231→8773.227 | FAIL |
| buy_reserve_to_fake_ms | 75.239→75.012 | 78.765→77.896 | PASS |
| healthy_quote_to_fake_ms | 27.123→28.331 | 28.706→32.073 | FAIL |
| first_hold_ms | 4056.766→4056.538 | 4057.657→4060.655 | FAIL |
| last_hold_ms | 8527.749→8527.492 | 8528.986→8528.796 | PASS |

### V4 n=15 job 164673461051, strict FAIL
| metric | mean old→new | p95 old→new | strict |
|---|---:|---:|---|
| whole_ms | 11192.717→11197.208 | 11202.213→11220.377 | FAIL |
| buy_reserve_to_fake_ms | 56.006→58.567 | 58.475→62.316 | FAIL |
| healthy_quote_to_fake_ms | 20.448→21.140 | 22.931→23.847 | FAIL |
| first_hold_ms | 4044.838→4045.380 | 4046.599→4047.649 | FAIL |
| last_hold_ms | 11022.691→11022.470 | 11023.669→11022.974 | PASS |

V4 full stock exact job164673460630 PASS: SQLite758 =730+28 declared skips,252.361s; PG758=739+19 declared skips,382.186s; native wire5/5 .885s. DA original selected25/25, overall strict15 FAIL (5/10 PASS); V4 all5/10/15 strict FAIL. Both exact completed overall failure, HOLD, no PR or operating adoption, no further micro-tuning or selective rerun.
