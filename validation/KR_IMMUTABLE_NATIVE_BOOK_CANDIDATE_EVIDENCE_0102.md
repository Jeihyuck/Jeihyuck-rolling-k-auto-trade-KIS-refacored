# KR immutable one-call native raw book proof — scoped isolated safety correction, performance HOLD

Base approved compact d232515e7375610fc4e94e9bcbdd788dbb818827. Previous validation-only exact source evidence 449b99ed91d55a78573d2dd1241647e7df38b994 (initial and corrected shared full book actual cost, mutable SHA-boundary actual SELL gross377/clock accepted and BUY gross25 accepted with old whole proof). No actual live source mutation observation, KIS auth, real orders, operating schema/DB/merge/deploy. Independent High design and exact source reviews; actual model ID not exposed. No persistent/cross-call cache or new receipt/order authority.

## 77d941a8 exact first corrected candidate, run53180200967
- Canonical captured immutable complete source bytes, SHA over that byte string then select from private decoded record, existing wrapper original ACK/clock/qty/conservation and lower amount/scope use same selected immutable bytes; standalone public recaptures, actual BUY paired proof/observation and current cash source same one call, standalone linked re-verifies whole book and exact original observation. No change durable schema/settlement policy/qty or source authority. Strict native JSON built-ins, native types, unsupported custom/tuples conservative reject. Sole stock test instrumentation changed two old lower symbol references to actual private decoder; original exact ACK SELECT count1 and economics/restart unchanged.
- Functional SELL13/13 actual PASS, independent healthy sibling10/gross940 in every case. BUY13/13 actual markers show identical original gross24 and raw/whole SHA across after-copy adversaries, but job failed only marker BASELINE printed not FIXED. Separate exact product test-only1cec1488/53180437604 BUY13/13 + direct public standalone wrong SHA4/coherent different obs2/restored PASS. Previous actual marker failure preserved. Standalone direct native SELL9 original gross2108000 and after-close actual KODEX source raw partial12/replay12/full33 gross1913999 verified, no change. Actual source before/canonical invalid/hash/time/gross denies; after snapshot external mutation unchanged original proof. No source authority or live acceptance.
- Full paired 5/10/15 with same 0/100/1000 synthetic older raw rows (09:10 earlier actual source; n actual KR native SELL full lifecycle, 6 balanced pairs/arm/size, one instrumented arm/size separately), exact all functional state/economics/native original proof, SQL unchanged; independent actual BUY full receipt→restart→cash/custody refresh same history sizes in n5 job. All n5/10/15 strict performance failures preserved. No selection/no rerun for favorable timing. Whole local isolated fixture quote/claim/reserve/arm/fake ACK/receipts/replay; not operating Tick or 96s full recovery. Actual n+history count synthetic (no known real full-book size).

### 77d n=5, job164681955476

SELL:0

| metric | mean old→candidate | p95 old→candidate | strict |
|---|---:|---:|---|
| whole_ms | 590.206→626.315 | 637.689→724.209 | FAIL |
| receipt_ms | 337.986→388.078 | 368.132→482.355 | FAIL |
| receive_ms | 187.528→228.928 | 203.131→327.158 | FAIL |

SELL:100

| metric | mean old→candidate | p95 old→candidate | strict |
|---|---:|---:|---|
| whole_ms | 608.444→720.497 | 728.550→944.271 | FAIL |
| receipt_ms | 346.121→450.258 | 357.822→687.551 | FAIL |
| receive_ms | 196.597→246.489 | 207.343→403.735 | FAIL |

SELL:1000

| metric | mean old→candidate | p95 old→candidate | strict |
|---|---:|---:|---|
| whole_ms | 827.349→847.224 | 1048.284→1119.348 | FAIL |
| receipt_ms | 473.018→585.321 | 586.168→847.851 | FAIL |
| receive_ms | 308.818→401.094 | 435.077→533.858 | FAIL |

BUY:0

| metric | mean old→candidate | p95 old→candidate | strict |
|---|---:|---:|---|
| whole_ms | 212.970→231.726 | 222.470→302.856 | FAIL |
| receipt_ms | 150.148→166.806 | 155.223→244.612 | FAIL |
| receive_ms | 73.955→80.927 | 75.821→112.107 | FAIL |
| full_ms | 242.825→259.905 | 256.113→331.796 | FAIL |
| cash_and_custody_ms | 25.235→23.662 | 28.572→24.295 | PASS |

BUY:100

| metric | mean old→candidate | p95 old→candidate | strict |
|---|---:|---:|---|
| whole_ms | 214.204→221.663 | 225.726→241.696 | FAIL |
| receipt_ms | 152.468→158.760 | 160.908→183.809 | FAIL |
| receive_ms | 77.746→81.634 | 86.528→105.621 | FAIL |
| full_ms | 258.895→250.263 | 332.652→271.561 | PASS |
| cash_and_custody_ms | 40.314→24.103 | 112.645→25.311 | PASS |

BUY:1000

| metric | mean old→candidate | p95 old→candidate | strict |
|---|---:|---:|---|
| whole_ms | 233.255→298.793 | 244.662→529.881 | FAIL |
| receipt_ms | 167.121→229.591 | 174.236→461.480 | FAIL |
| receive_ms | 89.246→152.728 | 92.282→384.526 | FAIL |
| full_ms | 267.069→335.747 | 283.644→565.022 | FAIL |
| cash_and_custody_ms | 29.591→32.557 | 38.366→45.044 | FAIL |

### 77d n=10, job164681955428

SELL:0

| metric | mean old→candidate | p95 old→candidate | strict |
|---|---:|---:|---|
| whole_ms | 814.616→808.670 | 881.402→818.554 | PASS |
| receipt_ms | 497.844→496.974 | 532.158→508.749 | PASS |
| receive_ms | 272.768→276.081 | 294.935→284.575 | FAIL |

SELL:100

| metric | mean old→candidate | p95 old→candidate | strict |
|---|---:|---:|---|
| whole_ms | 814.902→822.305 | 867.435→867.310 | FAIL |
| receipt_ms | 510.752→513.499 | 559.798→544.494 | FAIL |
| receive_ms | 295.530→292.743 | 342.665→309.929 | PASS |

SELL:1000

| metric | mean old→candidate | p95 old→candidate | strict |
|---|---:|---:|---|
| whole_ms | 930.122→1018.042 | 1047.102→1052.669 | FAIL |
| receipt_ms | 597.245→714.371 | 619.629→743.712 | FAIL |
| receive_ms | 374.006→482.870 | 386.912→505.867 | FAIL |

### 77d n=15, job164681955166

SELL:0

| metric | mean old→candidate | p95 old→candidate | strict |
|---|---:|---:|---|
| whole_ms | 1181.118→1202.582 | 1226.179→1399.602 | FAIL |
| receipt_ms | 728.919→736.100 | 775.791→787.573 | FAIL |
| receive_ms | 403.968→403.338 | 440.541→430.718 | PASS |

SELL:100

| metric | mean old→candidate | p95 old→candidate | strict |
|---|---:|---:|---|
| whole_ms | 1205.128→1207.839 | 1240.378→1282.039 | FAIL |
| receipt_ms | 757.443→770.769 | 782.189→810.534 | FAIL |
| receive_ms | 416.797→435.139 | 431.199→453.124 | FAIL |

SELL:1000

| metric | mean old→candidate | p95 old→candidate | strict |
|---|---:|---:|---|
| whole_ms | 1335.579→1561.611 | 1380.384→1651.379 | FAIL |
| receipt_ms | 904.956→1092.324 | 925.284→1207.758 | FAIL |
| receive_ms | 565.231→749.602 | 578.482→862.691 | FAIL |

Observed old full whole-book SHA profile n10 hist1000 88.112ms→candidate full capture130.492ms; n15 hist1000 137.252→198.617ms, plus whole book decode/selection cost not included in capture marker. Different operations, diagnostic attribution not same exclusive component, no speed claim. 
## 1bd4669b exact alternate (genuinely different source-copy layout), run53180999586
- One recursive exact plain native JSON copy into isolated private built-in tree; all leaves exact immutable primitive, nested dict/list fully copied, no mutable caller alias. Canonical immutable bytes from this single owned copy SHA exact expected; select/validate original every odno/unique exact target from same private tree, return immutable selected-row bytes and source metadata/bytes only, discard tree. No full book JSON reparse, no public batch, no mutable proof shortcut, no external application cache. Original typed selection/ACK/clock/conservation and scope/economics/linked cash proof remain. Unknown unsupported shape fails closed. Source mutation before/during private copy (including nested) produces changed hash and typed deny; after-copy/before or after canonical serialization/after selection external source mutation cannot change already privately verified row. Native byte equivalence pure actual test nested lists/objects/Unicode escapes/negative-zero, not DB lexical guarantee. Existing caller-provided source auth flags are not independently authenticated KIS.
- D exact source and fixture PASS. Actual mutation SELL16/16 with healthy sibling10/gross940, BUY16/16 + direct public standalone wrong SHA4/coherent rehash mismatched obs2/restored exact proof and retained receipt/evidence1; direct lower SELL9 gross2108000, actual KODEX [12,12,33] gross1913999 original retained raw/after-close restart, pure canonical byte identity all3. All after-private-copy/before-bytes/gross/clock/alias/qty/nested/post-selection mutations preserve original source gross376 SELL/24 BUY and original row/whole SHA; prehash/before/during copy/serialize error/fresh matching-hash bad native clock/gross/unsupported tuple deny no target receipt/economics. Exact same original genuine sibling source progress. No real concurrent or operational source observation.

### 1bd n=5, job164684464722

SELL:0

| metric | mean old→alternate | p95 old→alternate | strict |
|---|---:|---:|---|
| whole_ms | 742.282→747.383 | 763.196→760.448 | FAIL |
| receipt_ms | 445.725→448.010 | 459.694→456.864 | FAIL |
| receive_ms | 246.681→248.550 | 255.417→251.509 | FAIL |

SELL:100

| metric | mean old→alternate | p95 old→alternate | strict |
|---|---:|---:|---|
| whole_ms | 748.190→759.703 | 760.473→779.188 | FAIL |
| receipt_ms | 453.897→460.178 | 464.291→470.740 | FAIL |
| receive_ms | 255.946→261.772 | 261.046→265.124 | FAIL |

SELL:1000

| metric | mean old→alternate | p95 old→alternate | strict |
|---|---:|---:|---|
| whole_ms | 855.181→879.115 | 863.431→888.169 | FAIL |
| receipt_ms | 550.211→574.723 | 566.509→587.204 | FAIL |
| receive_ms | 350.917→375.656 | 361.892→386.864 | FAIL |

BUY:0

| metric | mean old→alternate | p95 old→alternate | strict |
|---|---:|---:|---|
| whole_ms | 273.301→278.831 | 279.982→296.413 | FAIL |
| receipt_ms | 194.877→196.846 | 201.826→202.175 | FAIL |
| receive_ms | 94.052→94.855 | 97.855→97.443 | FAIL |
| full_ms | 310.321→316.504 | 315.921→334.883 | FAIL |
| cash_and_custody_ms | 30.964→31.706 | 31.755→32.373 | FAIL |

BUY:100

| metric | mean old→alternate | p95 old→alternate | strict |
|---|---:|---:|---|
| whole_ms | 279.132→282.844 | 284.478→285.981 | FAIL |
| receipt_ms | 199.267→200.878 | 202.646→203.618 | FAIL |
| receive_ms | 97.827→97.060 | 100.304→97.588 | PASS |
| full_ms | 317.919→320.512 | 323.560→323.142 | FAIL |
| cash_and_custody_ms | 32.867→32.076 | 34.678→33.049 | PASS |

BUY:1000

| metric | mean old→alternate | p95 old→alternate | strict |
|---|---:|---:|---|
| whole_ms | 301.708→309.658 | 308.144→330.820 | FAIL |
| receipt_ms | 216.051→223.172 | 221.459→237.160 | FAIL |
| receive_ms | 114.124→121.330 | 116.564→129.375 | FAIL |
| full_ms | 343.353→352.054 | 350.445→374.667 | FAIL |
| cash_and_custody_ms | 35.923→36.732 | 36.586→37.876 | FAIL |

### 1bd n=10, job164684464779

SELL:0

| metric | mean old→alternate | p95 old→alternate | strict |
|---|---:|---:|---|
| whole_ms | 1285.486→1290.831 | 1328.306→1360.734 | FAIL |
| receipt_ms | 787.762→788.135 | 828.897→840.833 | FAIL |
| receive_ms | 429.515→432.623 | 445.118→455.777 | FAIL |

SELL:100

| metric | mean old→alternate | p95 old→alternate | strict |
|---|---:|---:|---|
| whole_ms | 1293.753→1319.548 | 1327.264→1355.594 | FAIL |
| receipt_ms | 791.403→815.366 | 819.071→838.893 | FAIL |
| receive_ms | 444.829→459.379 | 463.081→480.945 | FAIL |

SELL:1000

| metric | mean old→alternate | p95 old→alternate | strict |
|---|---:|---:|---|
| whole_ms | 1499.137→1516.529 | 1551.732→1587.678 | FAIL |
| receipt_ms | 986.949→1010.007 | 1037.485→1050.410 | FAIL |
| receive_ms | 625.398→654.024 | 657.065→677.785 | FAIL |

### 1bd n=15, job164684464673

SELL:0

| metric | mean old→alternate | p95 old→alternate | strict |
|---|---:|---:|---|
| whole_ms | 1194.035→1203.796 | 1285.883→1265.255 | FAIL |
| receipt_ms | 732.616→741.341 | 815.482→783.191 | FAIL |
| receive_ms | 403.763→406.564 | 452.365→438.130 | FAIL |

SELL:100

| metric | mean old→alternate | p95 old→alternate | strict |
|---|---:|---:|---|
| whole_ms | 1262.221→1253.025 | 1361.218→1387.925 | FAIL |
| receipt_ms | 783.410→772.481 | 844.554→832.377 | PASS |
| receive_ms | 435.840→431.385 | 469.415→468.432 | PASS |

SELL:1000

| metric | mean old→alternate | p95 old→alternate | strict |
|---|---:|---:|---|
| whole_ms | 1393.774→1412.064 | 1506.327→1501.800 | FAIL |
| receipt_ms | 914.536→942.462 | 1005.314→1010.538 | FAIL |
| receive_ms | 577.805→603.453 | 654.290→635.421 | FAIL |

## Exact full stock, final disposition
77d stock job164681955421 PASS SQLite758(730+28 declared skips)251.049s; PG758(739+19 declared skips)415.536s; native wire5/5 .613s. Separate focused1cec BUY proof tests same exact77d product PASS, original marker failure retained. 1bd stock job164684464794 PASS SQLite758(730+28)180.165s PG758(739+19)363.515s native wire5/5 .594s. Both full paired scopes all functional and exact state/SQL invariants, both overall strict5/10/15 FAIL. Alternative observed much smaller large-book overhead versus own old comparison (hist1000 SELL whole +2.80/+1.16/+1.31% rather than previous mixed much larger regressions), not cross-host speed proof. Primary source integrity benefit isolated, performance cost unresolved. **HOLD both, no PR or adoption, no further micro-tuning or selective rerun.** True operating shared raw native source and formal acceptance remain unproven. No actual concurrent native source corruption inferred, no 96s attribution.
