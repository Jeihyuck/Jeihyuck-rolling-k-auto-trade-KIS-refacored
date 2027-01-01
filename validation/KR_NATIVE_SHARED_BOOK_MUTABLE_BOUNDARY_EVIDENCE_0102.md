# KR complete raw native book repeated validation + deterministic mutable source boundary (validation only)

Approved d232515e7375610fc4e94e9bcbdd788dbb818827, original native receipt/economics/ACK paths unchanged. Prior #559/#573/#576, #876 current lineage and #877 lower drain distinct. Independent High original diagnostic, corrected fixture and mutation diagnostic static PASS. Source rows synthetic native-shaped complete same broker date, no authenticated original archive or actual operational 96s attribution, no real KIS/orders/operating DB/schema/merge.

## Actual repeated book baseline
d75e16b9 run53178519955 3/3: 63 actual native-shaped PG SELL full lifecycles (5/10/15, 6 plain balanced +1 instrumented per 0/100/1000 distinct extra rows),3 separate actual native BUY lifecycle controls. Initial measured plain whole includes unused adverse book construction, BUY extra clock10:00 later than original 09:38; preserve results but don't interpret as clean chronology. Named SELL receipt cohort still exact source scans. Corrected12a8b379 run53178701070 3/3 same63+3 scope, actual earlier 09:10 asserted against each original native timestamp, unused adverse construction only instrumented. Actual fake/ACK for n existing holdings; same complete synthetic raw book per current original receipt, partial4/full10 exact gross940/symbol, qty10 each, duplicate receive/drain + stale partial replay exact, 2n evidence/receipts and terminal reservation, custody0/cash uncertain. Six raw contradictions deny and no receipt/application before valid control. No archived rows applied. BUY single actual original quantity2 gross49, receipt restart, exact source cash refresh/custody verified, raw cash source extra rows retained no synthesized source. Six plain permutations same host per load, instrumented call counts separate, 0/100/1000 not known operating book sizes. Whole includes already-prepared native context quote→reserve→arm/dispatch→ACK→receipt/readback boundary excl fixture setup; plain excludes adversarial variants. Receipt includes five actual per-symbol receive phases and all drain/replay. SQL same by history size. Hash sums from separate instrumented run, nested inside actual receipt elapsed, not additive cost or production speed.


### initial d75 caveat, n=5, job164676644348
| extra source rows | whole mean/p95 ms | receipt mean/p95 ms | receive mean/p95 ms | profiled full SHA sum ms | receive SQL |
|---:|---:|---:|---:|---:|---:|
| 0 | 604.416/678.827 | 362.600/402.774 | 192.996/201.687 | 0.789 | 145 |
| 100 | 605.089/654.027 | 370.686/403.176 | 213.158/241.092 | 7.897 | 145 |
| 1000 | 716.636/775.208 | 460.809/502.029 | 290.442/312.734 | 66.414 | 145 |

### initial d75 caveat, n=10, job164676643898
| extra source rows | whole mean/p95 ms | receipt mean/p95 ms | receive mean/p95 ms | profiled full SHA sum ms | receive SQL |
|---:|---:|---:|---:|---:|---:|
| 0 | 1015.448/1045.091 | 628.153/639.107 | 344.230/353.840 | 2.200 | 290 |
| 100 | 1021.221/1089.948 | 641.087/645.961 | 359.092/363.513 | 15.285 | 290 |
| 1000 | 1194.859/1225.527 | 791.081/822.115 | 503.276/524.220 | 127.207 | 290 |

### initial d75 caveat, n=15, job164676644130
| extra source rows | whole mean/p95 ms | receipt mean/p95 ms | receive mean/p95 ms | profiled full SHA sum ms | receive SQL |
|---:|---:|---:|---:|---:|---:|
| 0 | 1456.407/1553.639 | 900.536/988.324 | 493.188/556.740 | 3.727 | 435 |
| 100 | 1474.310/1513.520 | 913.736/960.376 | 498.717/532.026 | 20.268 | 435 |
| 1000 | 1632.321/1689.724 | 1075.924/1108.310 | 670.062/675.861 | 164.300 | 435 |

### corrected 12a8, n=5, job164677217082
| extra source rows | whole mean/p95 ms | receipt mean/p95 ms | receive mean/p95 ms | profiled full SHA sum ms | receive SQL |
|---:|---:|---:|---:|---:|---:|
| 0 | 658.535/686.564 | 407.332/435.105 | 225.484/243.060 | 0.918 | 145 |
| 100 | 665.768/694.552 | 407.486/420.124 | 229.382/235.417 | 9.430 | 145 |
| 1000 | 795.018/880.027 | 529.403/612.926 | 337.651/377.055 | 80.686 | 145 |

### corrected 12a8, n=10, job164677217264
| extra source rows | whole mean/p95 ms | receipt mean/p95 ms | receive mean/p95 ms | profiled full SHA sum ms | receive SQL |
|---:|---:|---:|---:|---:|---:|
| 0 | 1320.327/1346.428 | 829.584/849.933 | 454.387/462.435 | 2.814 | 290 |
| 100 | 1369.624/1414.869 | 867.194/887.241 | 485.289/496.427 | 20.627 | 290 |
| 1000 | 1568.420/1617.074 | 1052.150/1073.357 | 672.648/690.049 | 165.747 | 290 |

### corrected 12a8, n=15, job164677217343
| extra source rows | whole mean/p95 ms | receipt mean/p95 ms | receive mean/p95 ms | profiled full SHA sum ms | receive SQL |
|---:|---:|---:|---:|---:|---:|
| 0 | 1113.611/1155.573 | 705.388/744.915 | 385.821/417.991 | 2.988 | 435 |
| 100 | 1121.174/1151.037 | 704.659/744.991 | 393.019/420.508 | 15.466 | 435 |
| 1000 | 1266.774/1306.360 | 837.328/861.136 | 529.863/546.522 | 127.920 | 435 |

Corrected actual current partial receive with n10+1000: wrapper order-number calls10,100; lower10,110 including per-order canonical ACK plus exactly10 full SHA. BUY partial 0/100/1000 source noise exact native decoder and linked proof order-number6/206/2006; whole full hash1. Large synthetic source repeated hash/scan material measured, no operating 96s claim or inference actual authenticated full book producer. No persistent cache authorized.

## Actual mutable-book baseline ebe673fa / 53179040869,2/2 jobs and8/8 cases
At exact current ordinary SELL wrapper verifies original ACK/timestamp/conservation on mutable row. Lower actual whole SHA returns expected original digest, then deterministic test mutates same source raw dictionary before original lower row read (not actual observed operational concurrent mutation). Ordinary PB1 source proof retained original whole SHA but row hash/new economics/clock disagreed. Normal actual376 KRW partial applied; prehash same mutated raw old SHA denied no app; post-SHA gross376→377 accepted and APPLIED377; post-SHA timestamp11:10→13:00 accepted APPLIED376. Healthy independent same fixture sibling fresh coherent native source fake1/ACK/partial/full10 gross940 duplicate0, never repaired bad target. BUY normal24, prehash old SHA denied, post-SHA coherent gross24→25+display25 accepted APPLIED25 with old full SHA and changed raw row, while clock13:00 correctly denied existing exact bound original BUY proof before receipt. Original lower clock guard differs by side, not weakened. Actual source data all synthetic. This establishes narrow local source integrity issue separate from performance; no live failure occurrence, no operating change, no authority. Next privately captured exact canonical immutable bytes per call before wrapper and lower, all original row/time/amount checks same exact selected record, no cross-call result cache; design only until exact corrected safety/performance full CI. 
